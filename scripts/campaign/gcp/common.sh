#!/usr/bin/env bash
# common.sh: helpers the GCP scripts share. Sourced, never run.
# shellcheck disable=SC2034
GCP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=scripts/campaign/gcp/config.sh
source "$GCP_DIR/config.sh"

gcp_log() {
	local line
	line="$(date -Is) ${0##*/}: $*"
	printf '%s\n' "$line" >&2
	if [[ -n ${GCP_LOG:-} ]]; then printf '%s\n' "$line" >>"$GCP_LOG" || true; fi
}

# gc <args>: gcloud, logged.
gc() {
	gcp_log "gcloud $*"
	gcloud "$@"
}

# vm_rows: the GCP_VMS rows, one per line.
vm_rows() { printf '%s\n' "${GCP_VMS[@]}"; }
vm_field() { # vm_field <name> <index 1..6>
	vm_rows | awk -F'|' -v n="$1" -v i="$2" '$1 == n { print $i; exit }'
}
vm_is_ours() { vm_rows | awk -F'|' -v n="$1" '$1 == n { f = 1 } END { exit !f }'; }
# vm_names_for <set>: pc00 first, then the set's peers. uneven-small = uneven
# without the 8-vCPU peer (quota fallback). all = every measured VM.
vm_names_for() {
	local set="$1" want="$1"
	if [[ $set =~ ^scale-([0-9]+)$ ]]; then
		vm_rows | awk -F'|' -v n="${BASH_REMATCH[1]}" '$4 == "all" { print $1 } $4 == "scale" && k++ < n { print $1 }'
		return
	fi
	[[ $set == uneven-small ]] && want=uneven
	vm_rows | awk -F'|' -v s="$want" -v set="$set" '
		$4 == "all" || s == "all" { print $1; next }
		{ n = split($4, a, ","); for (i = 1; i <= n; i++) if (a[i] == s) {
			if (set == "uneven-small" && $3 == "t2d-standard-8") next
			print $1 } }'
}
# zone_for <name> <layout>
zone_for() {
	local key
	case "$2" in
		regions | smoke) key="$(vm_field "$1" 6)" ;;
		*) key="$(vm_field "$1" 5)" ;;
	esac
	case "$key" in
		central) printf '%s\n' "$GCP_ZONE_CENTRAL" ;;
		east) printf '%s\n' "$GCP_ZONE_EAST" ;;
		west) printf '%s\n' "$GCP_ZONE_WEST" ;;
		*) return 1 ;;
	esac
}
vcpus_of() { local t="$1"; printf '%s\n' "${t##*-}"; }
# gcp_instances: "name<TAB>zone<TAB>ip<TAB>status" for every instance in the project.
gcp_instances() {
	gc compute instances list --format="value(name,zone.basename(),networkInterfaces[0].networkIP,status)"
}

# --- run plan ---------------------------------------------------------------
# Hours per set block from config.sh's GCP_EST_* or, once the driver has run
# e23.sh/e24.sh --estimate after calibrate, from $GCP_PLAN_BLOCKS (tab rows:
# layout label, set label, E23 hours; plus _e24, _ablation, _feat, _runs rows).
# The up-front estimate, every VM's --max-run-duration and the status ETA
# all read the plan from here.

# _fl <awk expression>: its value, 2 decimals (bash has no floats).
_fl() { awk "BEGIN { printf \"%.2f\", $1 }"; }
_fgt() { awk -v a="$1" -v b="$2" 'BEGIN { exit !(a + 0 > b + 0) }'; }

# gcp_layout_label / gcp_set_label: the names e23.sh's campaign file and its
# E23-BLOCK lines use: zone-delay is the zone layout with netem delay, the
# smoke stands in for regions, uneven-small and smoke are the uneven set, and
# the local backend's layout is "local".
gcp_layout_label() {
	if [[ ${RUN_PAPER_BACKEND:-gcp} == local ]]; then echo local; return; fi
	case "$1" in zone-delay) echo zone ;; smoke) echo regions ;; *) echo "$1" ;; esac
}
gcp_set_label() { case "$1" in uneven-small | smoke) echo uneven ;; *) echo "$1" ;; esac; }

_plan_get() { # _plan_get <_key>: a special row of the driver's plan, else empty
	[[ -s ${GCP_PLAN_BLOCKS:-} ]] || return 0
	awk -F'\t' -v k="$1" '$1 == k { print $3; exit }' "$GCP_PLAN_BLOCKS"
}
_plan_has_blocks() {
	[[ -s ${GCP_PLAN_BLOCKS:-} ]] && awk -F'\t' '$1 !~ /^_/ { f = 1 } END { exit !f }' "$GCP_PLAN_BLOCKS"
}

# gcp_e23_hours <layout> <set>: E23 hours of one set block (0: no point left).
gcp_e23_hours() {
	local ll sl key
	ll="$(gcp_layout_label "$1")" sl="$(gcp_set_label "$2")"
	if _plan_has_blocks; then
		awk -F'\t' -v l="$ll" -v s="$sl" '$1 == l && $2 == s { h += $3 } END { printf "%.2f\n", h + 0 }' "$GCP_PLAN_BLOCKS"
		return
	fi
	key="$ll.$sl"
	if [[ -n ${GCP_EST_E23_H[$key]+x} ]]; then
		printf '%s\n' "${GCP_EST_E23_H[$key]}"
	else
		gcp_log "plan: config.sh has no E23 hours for $key; using GCP_EST_E23_OTHER_H=$GCP_EST_E23_OTHER_H"
		printf '%s\n' "$GCP_EST_E23_OTHER_H"
	fi
}

# gcp_block_hours <layout> <set>: a block's hours at most (setup, E23, and E5
# and the once-per-run steps in case it is the first): what its VMs must outlive.
gcp_block_hours() {
	_fl "$GCP_EST_SETUP_H + $(gcp_e23_hours "$1" "$2") + $GCP_EST_E5_H + $GCP_EST_ONCE_H"
}

# gcp_set_vcpus <set>: vCPUs of the set's VMs other than pc00.
gcp_set_vcpus() {
	local n s=0
	for n in $(vm_names_for "$1"); do
		[[ $(vm_field "$n" 4) == all ]] && continue
		s=$((s + $(vcpus_of "$(vm_field "$n" 3)")))
	done
	echo "$s"
}

# gcp_set_nvms <set>: the set's VMs other than pc00
gcp_set_nvms() { vm_names_for "$1" | grep -vc '^pp-pc00$' || true; }

# gcp_backstop_h <hours>: whole hours, GCP_BACKSTOP_MARGIN_PCT over, at least
# GCP_BACKSTOP_MIN_H.
gcp_backstop_h() {
	awk -v h="$1" -v p="$GCP_BACKSTOP_MARGIN_PCT" -v m="$GCP_BACKSTOP_MIN_H" \
		'BEGIN { b = h * (100 + p) / 100; c = int(b); if (c < b) c++; if (c < m) c = m; print c }'
}

# gcp_plan [run|smoke]: PLAN-BLOCK lines (hours, vCPUs, backstop), PLAN-SKIP
# for a block with no E23 point, then one PLAN-TOTAL line: hours of the whole
# run and its parts (E5, E23 with the ablation and feat inside, E24, setup,
# once-per-run steps), vCPU-hours, VM-hours, USD and INR (vCPUs, the driver,
# and per VM-hour its disk and the NAT gateway as extras_usd; NAT traffic,
# egress and IAP add a few USD more), pc00's and the driver's backstops.
gcp_plan() {
	local mode="${1:-run}" layout set_ e23 h v first_l first_r=1 src=config n k
	local tot=0 e5=0 e23t=0 setup=0 once=0 vh=0 e24 abl feat scale_h=0 pc00v vmh=0
	local -a ns=()
	pc00v="$(vcpus_of "$(vm_field pp-pc00 3)")"
	if [[ $mode == smoke ]]; then
		tot="$GCP_EST_SMOKE_H" v="$(gcp_set_vcpus smoke)"
		echo "PLAN-BLOCK smoke smoke hours=$tot vcpus=$v backstop=$(gcp_backstop_h "$tot")h"
		vh="$(_fl "($v + $pc00v) * $tot")" vmh="$(_fl "$(gcp_set_nvms smoke) * $tot")"
		e24=0 abl=0 feat=0
	else
		_plan_has_blocks && src=driver-estimate
		for layout in $GCP_LAYOUTS; do
			first_l=1
			for set_ in $GCP_SETS; do
				e23="$(gcp_e23_hours "$layout" "$set_")"
				if ! _fgt "$e23" 0; then
					echo "PLAN-SKIP $layout $set_ (no E23 point left in the plan)"
					continue
				fi
				h="$(_fl "$GCP_EST_SETUP_H + $e23 + $first_l * $GCP_EST_E5_H + $first_r * $GCP_EST_ONCE_H")"
				v="$(gcp_set_vcpus "$set_")"
				echo "PLAN-BLOCK $layout $set_ hours=$h vcpus=$v backstop=$(gcp_backstop_h "$(gcp_block_hours "$layout" "$set_")")h"
				tot="$(_fl "$tot + $h")" e23t="$(_fl "$e23t + $e23")" setup="$(_fl "$setup + $GCP_EST_SETUP_H")"
				e5="$(_fl "$e5 + $first_l * $GCP_EST_E5_H")" once="$(_fl "$once + $first_r * $GCP_EST_ONCE_H")"
				vh="$(_fl "$vh + $v * $h")" vmh="$(_fl "$vmh + $(gcp_set_nvms "$set_") * $h")"
				first_l=0 first_r=0
			done
		done
		e24="$(_plan_get _e24)" e24="${e24:-$GCP_EST_E24_H}"
		read -r -a ns <<<"${GCP_SCALE_NS:-}"
		k=${#ns[@]}
		((k > 0)) || e24=0
		for n in "${ns[@]}"; do
			h="$(_fl "$GCP_EST_SETUP_H + $e24 / $k")" v="$(gcp_set_vcpus "scale-$n")"
			echo "PLAN-BLOCK scale scale-$n hours=$h vcpus=$v"
			tot="$(_fl "$tot + $h")" setup="$(_fl "$setup + $GCP_EST_SETUP_H")" scale_h="$(_fl "$scale_h + $h")"
			vh="$(_fl "$vh + $v * $h")" vmh="$(_fl "$vmh + $(gcp_set_nvms "scale-$n") * $h")"
		done
		((k == 0)) || echo "PLAN-SCALE hours=$scale_h backstop=$(gcp_backstop_h "$scale_h")h"
		abl="$(_plan_get _ablation)" abl="${abl:-$GCP_EST_ABLATION_H}"
		feat="$(_plan_get _feat)" feat="${feat:-$GCP_EST_FEAT_H}"
	fi
	vh="$(_fl "$vh + $pc00v * $tot")"
	# pc00 and the driver run the whole time; each VM-hour adds disk and NAT
	vmh="$(_fl "$vmh + 2 * $tot")"
	local usd inr extras
	extras="$(_fl "$vmh * $GCP_PRICE_VM_EXTRA_H_USD")"
	usd="$(_fl "$vh * $GCP_PRICE_VCPU_H_USD + $tot * $GCP_PRICE_DRIVER_H_USD + $extras")"
	inr="$(awk -v u="$usd" -v r="$GCP_INR_PER_USD" 'BEGIN { printf "%d", u * r + 0.5 }')"
	echo "PLAN-TOTAL mode=$mode hours=$tot e5=$e5 e23=$e23t ablation=$abl feat=$feat e24=$e24 setup=$setup once=$once vcpu_h=$vh vm_h=$vmh extras_usd=$extras usd=$usd inr=$inr pc00_backstop=$(gcp_backstop_h "$tot")h driver_backstop=$GCP_DRIVER_MAX_RUN cost_stop_inr=$GCP_COST_STOP_INR source=$src"
}

# gcp_max_run <name> <set> <layout>: the VM's --max-run-duration: pc00 the
# whole run (or the smoke), a scale peer the whole scale part (they grow in
# place), any other peer its block, each plus the margin.
gcp_max_run() {
	local name="$1" set_="$2" layout="$3" h
	if [[ $set_ == smoke ]]; then
		h="$GCP_EST_SMOKE_H"
	elif [[ $(vm_field "$name" 4) == all ]]; then
		h="$(gcp_plan run | sed -n 's/^PLAN-TOTAL .* hours=\([0-9.]*\) .*/\1/p')"
	elif [[ $set_ == scale-* ]]; then
		h="$(gcp_plan run | sed -n 's/^PLAN-SCALE hours=\([0-9.]*\) .*/\1/p')"
	else
		h="$(gcp_block_hours "$layout" "$set_")"
	fi
	[[ -n $h ]] || { gcp_log "plan: no hours for $name in $set_ $layout; backstop from GCP_EST_E23_OTHER_H"; h="$GCP_EST_E23_OTHER_H"; }
	printf '%sh\n' "$(gcp_backstop_h "$h")"
}
