#!/usr/bin/env bash
# vms.sh: the measured VMs (config.sh GCP_VMS), never anything else.
#
#   vms.sh create <set> <layout>   create the set's VMs (pc00 + peers) that do
#                                  not exist yet; an existing name is reused only
#                                  when its zone and labels are what create would
#                                  give it, else deleted and created again
#   vms.sh wait <set> <layout> [timeout_s]
#                                  wait for each VM's LAB-PC line on its serial
#                                  console; an ERROR line or the timeout fails
#   vms.sh delete --measured | NAME...
#                                  delete existing VMs of ours (config names only)
#   vms.sh status                  one line per VM of ours: name zone status ip
#
# create needs GCP_DRIVER_IP and GCP_LABPC_SHA256 (run-paper.sh sets them from
# the driver's serve.sh): the startup script fetches lab-pc.sh from the driver,
# checks its sha256 and runs it. Every VM gets --max-run-duration (cost
# backstop, then deleted: common.sh gcp_max_run, its planned hours + 50 %;
# pc00 the whole run), no external address, no service account; each VM's
# backstop is logged to $LAB/gcp-vm-backstops.tsv. Labels say what a VM was
# made for: pp_phase (smoke|run), pp_layout and pp_set (pc00: all, kept the
# whole run; scale peers: scale, grown in place), pp_region and pp_life (its
# backstop): a VM left by the smoke, another layout or set, or with another
# backstop is never taken over by the run.
# Each create/delete is appended to $LAB/gcp-vm-events.tsv for the cost estimate.
set -euo pipefail
# shellcheck source=scripts/campaign/gcp/common.sh
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"
LAB="${LAB_RESULTS:-$(git -C "$GCP_DIR" rev-parse --show-toplevel)/results/lab}"
mkdir -p "$LAB"
EVENTS="$LAB/gcp-vm-events.tsv"

event() { printf '%s\t%s\t%s\t%s\n' "$(date +%s)" "$1" "$2" "$3" >>"$EVENTS"; }

# listing: "name<TAB>zone<TAB>pp_phase=..,pp_layout=..,pp_set=..,pp_region=..,pp_life=.."
# for every instance (empty values for a VM without our labels)
listing() {
	gc compute instances list --format="value(name,zone.basename(),labels.pp_phase,labels.pp_layout,labels.pp_set,labels.pp_region,labels.pp_life)" |
		awk -F'\t' '{ printf "%s\t%s\tpp_phase=%s,pp_layout=%s,pp_set=%s,pp_region=%s,pp_life=%s\n", $1, $2, $3, $4, $5, $6, $7 }'
}
# labels_for <name> <set> <layout> <life>: the labels create gives the VM
labels_for() {
	local name="$1" set_="$2" layout="$3" life="$4" phase=run zone
	[[ $set_ == smoke ]] && phase=smoke
	if [[ $(vm_field "$name" 4) == all ]]; then layout=all set_=all
	elif [[ $set_ == scale-* ]]; then layout=scale set_=scale; fi
	zone="$(zone_for "$name" "$3")" || return 1
	printf 'pp_phase=%s,pp_layout=%s,pp_set=%s,pp_region=%s,pp_life=%s\n' "$phase" "$layout" "$set_" "${zone%-*}" "$life"
}
# recorded_life <name>: the backstop this tree created the VM with (its last
# create here), empty when this tree never created it
recorded_life() {
	awk -F'\t' -v n="$1" '$2 == n { h = $4 } END { if (h != "") print h "h" }' "$LAB/gcp-vm-backstops.tsv" 2>/dev/null || true
}

# create: the missing VMs of the set, one gcloud call per (zone, type,
# backstop, labels) group, so a 32-peer set is one call. An existing name is
# reused when its zone and labels match (backstop: the one this tree created
# it with, so a plan revised after calibrate never churns pc00); otherwise
# it is deleted and created again (VM-REPLACED).
create() {
	local set="$1" layout="$2" name zone type have region g dur row want got life lab
	local -A group=()
	local -a order=() names=()
	have="$(listing)" || { gcp_log "create: listing the instances failed"; return 1; }
	for name in $(vm_names_for "$set"); do
		zone="$(zone_for "$name" "$layout")" || { gcp_log "create: no zone for $name in $layout"; return 1; }
		dur="$(gcp_max_run "$name" "$set" "$layout")"
		row="$(awk -F'\t' -v n="$name" '$1 == n' <<<"$have")"
		if [[ -n $row ]]; then
			life="$(recorded_life "$name")"
			want="$zone $(labels_for "$name" "$set" "$layout" "${life:-$dur}")"
			got="$(awk -F'\t' '{ print $2, $3 }' <<<"$row")"
			if [[ $got == "$want" ]]; then
				gcp_log "create: $name exists ($got); reused"
				continue
			fi
			echo "VM-REPLACED $name: it is $got, set $set in $layout needs $want; deleting it and creating it again"
			gc compute instances delete "$name" --zone="${got%% *}" --quiet </dev/null || { gcp_log "create: deleting $name ($got) failed"; return 1; }
			event delete "$name" 0
		fi
		lab="$(labels_for "$name" "$set" "$layout" "$dur")"
		g="$zone $(vm_field "$name" 3) $dur $lab"
		[[ -n ${group[$g]+x} ]] || order+=("$g")
		group[$g]+="$name "
	done
	for g in "${order[@]}"; do
		read -r zone type dur lab <<<"$g"
		read -r -a names <<<"${group[$g]}"
		region="${zone%-*}"
		: "${GCP_DRIVER_IP:?GCP_DRIVER_IP unset (run-paper.sh sets it)}" "${GCP_LABPC_SHA256:?GCP_LABPC_SHA256 unset}"
		gc compute instances create "${names[@]}" --zone="$zone" --machine-type="$type" \
			--subnet="$GCP_NET-$region" --no-address \
			--image-family="$GCP_IMAGE_FAMILY" --image-project="$GCP_IMAGE_PROJECT" \
			--boot-disk-size="${GCP_DISK_GB}GB" --boot-disk-type="$GCP_DISK_TYPE" \
			--max-run-duration="$dur" --instance-termination-action=DELETE \
			--no-service-account --no-scopes --labels="pp-lab=measured,$lab" \
			--metadata=lab-driver-ip="$GCP_DRIVER_IP",lab-sha256="$GCP_LABPC_SHA256",lab-user="$GCP_LAB_USER" \
			--metadata-from-file=startup-script="$GCP_DIR/startup.sh" ||
			{ gcp_log "create: ${names[*]} failed"; return 1; }
		for name in "${names[@]}"; do
			event create "$name" "$(vcpus_of "$type")"
			printf '%s\t%s\t%s\t%s\n' "$(date +%s)" "$name" "$set" "${dur%h}" >>"$LAB/gcp-vm-backstops.tsv"
		done
		gcp_log "create: ${names[*]} with --max-run-duration=$dur (set $set, layout $layout)"
	done
}

wait_ready() {
	local set="$1" layout="$2" timeout="${3:-1500}" name zone t0 out pending
	t0=$(date +%s)
	pending="$(vm_names_for "$set")"
	while [[ -n $pending ]]; do
		local next=""
		for name in $pending; do
			zone="$(zone_for "$name" "$layout")"
			out="$(gcloud compute instances get-serial-port-output "$name" --zone="$zone" 2>/dev/null || true)"
			if grep -q 'LAB-PC host=' <<<"$out"; then
				gcp_log "ready: $name $(grep -o 'LAB-PC host=.*' <<<"$out" | tail -1)"
			elif grep -q 'LAB-SETUP-ERROR' <<<"$out"; then
				echo "VM-ERROR $name: $(grep -o 'LAB-SETUP-ERROR.*' <<<"$out" | tail -1)"
				return 1
			else
				next+="$name "
			fi
		done
		pending="${next% }"
		[[ -z $pending ]] && break
		if (($(date +%s) - t0 > timeout)); then
			echo "VM-TIMEOUT no LAB-PC line after ${timeout}s from: $pending"
			return 1
		fi
		sleep "${GCP_POLL_S:-20}"
	done
	echo "VMS-READY $set"
}

delete() {
	local -a want=() names=()
	local name zone _ip _st
	if [[ ${1:-} == --measured ]]; then
		mapfile -t want < <(vm_names_for all)
	else
		for name in "$@"; do
			if vm_is_ours "$name"; then want+=("$name"); else gcp_log "delete: $name is not in config.sh; left alone"; fi
		done
	fi
	while IFS=$'\t' read -r name zone _ip _st; do
		[[ -n $name ]] || continue
		for w in "${want[@]}"; do
			if [[ $w == "$name" ]]; then
				# </dev/null: this loop reads the instance list on stdin
				gc compute instances delete "$name" --zone="$zone" --quiet </dev/null || { gcp_log "delete: $name failed"; return 1; }
				event delete "$name" 0
				names+=("$name")
			fi
		done
	done < <(gcp_instances)
	echo "DELETED ${names[*]:-nothing}"
}

# status: our VMs that exist; a failed listing fails (never "none" by mistake)
status() {
	local all name zone ip st
	all="$(gcp_instances)" || { gcp_log "status: listing the instances failed"; return 1; }
	while IFS=$'\t' read -r name zone ip st; do
		[[ -n $name ]] || continue
		if vm_is_ours "$name"; then printf '%s %s %s %s\n' "$name" "$zone" "$st" "$ip"; fi
	done <<<"$all"
	return 0
}

case "${1:-}" in
	create) create "${2:?set}" "${3:?layout}" ;;
	wait) wait_ready "${2:?set}" "${3:?layout}" "${4:-1500}" ;;
	delete) shift; delete "$@" ;;
	status) status ;;
	*) awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0" >&2; exit 1 ;;
esac
