#!/usr/bin/env bash
# run-paper.sh: the paper's GCP measurements, start to teardown. Run from a
# checkout in Cloud Shell; the long parts run on the driver VM under
# systemd --user, so closing the browser does not stop them.
#
#   quota         read-only: OK/LOW per quota metric with the need; exit 2 if LOW
#   up            network, driver VM (repo at GCP_PIN_COMMIT), driver tools, serve.sh
#   smoke         pc00 + 2 peers in two regions, cable, GT50_10 x all arms x 1, E5 once
#   run           every layout x set: create VMs, LAB-PC wait, install, venv,
#                 calibrate, network baseline per profile, E5 once per layout, E23,
#                 delete the set's VMs; then E24 scale: pc00 + N peers (N in
#                 GCP_SCALE_NS, grown in place); resumable (a finished step is never redone)
#   estimate      offline: the plan per set block and in total (E5, E23 with its
#                 ablation and extras, E24, setup), USD/INR and the backstops
#   status        one screen: phase, plan, runs done/total, ETA, last error, Ray, cost
#   fetch         collect.sh into a fresh folder + one tarball on the driver,
#                 copied to Cloud Shell; safe to repeat
#   down          every VM, the driver, NATs, routers, firewall rules, subnets, VPC,
#                 the driver's service account
#   nothing-left  exit 0 only when nothing these scripts create remains
#
# Guard rails: the same error 3 times in a row (or the cost estimate above
# GCP_COST_STOP_INR) stops the run, writes $LAB/BLOCKERS.md and deletes the
# measured VMs; the driver stays for fetch. Every VM is created with
# --max-run-duration of its planned hours + 50 % (pc00: the whole run). After
# calibrate the driver's own E23/E24 estimate replaces config's plan, and a set
# block left with no E23 point is skipped. RUN_PAPER_BACKEND=local runs the
# same steps on test-ubuntu-lab.sh containers and never calls gcloud.
set -euo pipefail
GCP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="${REPO:-$(git -C "$GCP_DIR" rev-parse --show-toplevel)}"
# shellcheck source=scripts/campaign/gcp/common.sh
source "$GCP_DIR/common.sh"
BACKEND="${RUN_PAPER_BACKEND:-gcp}"
CAMP="${RP_CAMPAIGN_DIR:-$REPO/scripts/campaign}"
LAB="${LAB_RESULTS:-$REPO/results/lab}"
export LAB_RESULTS="$LAB"
RP_STATE="${RP_STATE:-$LAB/gcp-run}"
UNIT=pp-paper-run

# Driver-side paths: on GCP the driver is where the inner run executes; on the
# local backend the driver is the ubudrv container.
if [[ $BACKEND == local ]]; then
	DCAMP="${RP_LOCAL_CAMP:-/repo/scripts/campaign}"
	DLAB="${RP_LOCAL_LAB_RESULTS:-/lab-results}"
	DREPO="$(dirname "$(dirname "$DCAMP")")"
	LOCAL_LAB="${RP_LOCAL_LAB:-$REPO/scripts/campaign/test-ubuntu-lab.sh}"
	read -r -a LOCAL_EXEC <<<"${RP_LOCAL_EXEC:-docker exec -i ubudrv bash -c}"
else
	DCAMP="$CAMP" DLAB="$LAB" DREPO="$REPO"
fi
if [[ $BACKEND == local ]]; then DGCP="${RP_LOCAL_GCP:-$DCAMP/gcp}"; else DGCP="$GCP_DIR"; fi

die() { echo "run-paper.sh: $*" >&2; exit 1; }
# usage: the header comment
usage() { awk 'NR > 1 && /^#/ { sub(/^# ?/, ""); print; next } NR > 1 { exit }' "$0"; }

# drv <cmd>: a shell command on the driver. stdin is /dev/null: a command
# never needs it, and in a `while read` loop it is the loop's list.
drv() {
	if [[ $BACKEND == local ]]; then
		# the container does not inherit this shell: hand over the campaign's
		# knobs (E23_*, E24_*, E5_*, CLUSTER_*, RAYWATCH_*) set here, e.g. a
		# rehearsal's CLUSTER_READY_S
		local pre="" v
		while IFS= read -r v; do pre+="export $v=$(q "${!v}"); "; done < <(compgen -e | grep -E '^(E2[34]|E5|CLUSTER|RAYWATCH)_' || true)
		"${LOCAL_EXEC[@]}" "$pre$1" </dev/null
	elif [[ ${RP_ON_DRIVER:-0} == 1 ]]; then
		bash -c "$1" </dev/null
	else
		gcloud compute ssh "$GCP_DRIVER" --zone="$GCP_ZONE_CENTRAL" --tunnel-through-iap --quiet --command="$1" </dev/null
	fi
}
q() { printf '%q' "$1"; }

# --- inner run (on the driver; on the host for the local backend) -----------

is_done() { [[ -f "$RP_STATE/done/$1" ]]; }
mark_done() { mkdir -p "$RP_STATE/done"; date -Is >"$RP_STATE/done/$1"; }
blocker() { mkdir -p "$LAB"; printf '%s %s\n' "$(date -Is)" "$*" >>"$LAB/BLOCKERS.md"; gcp_log "$*"; }

LAST_ERR="" ERR_COUNT=0
# note_error <msg>: the same message 3 times in a row stops the run.
note_error() {
	printf '%s %s\n' "$(date -Is)" "$1" >>"$RP_STATE/errors.log"
	if [[ $1 == "$LAST_ERR" ]]; then ERR_COUNT=$((ERR_COUNT + 1)); else LAST_ERR="$1" ERR_COUNT=1; fi
	if ((ERR_COUNT >= 3)); then stop_run "same error 3 times in a row: $1"; fi
}
stop_run() {
	blocker "STOP $1; measured VMs deleted, driver kept for fetch"
	echo "STOPPED $1" >"$RP_STATE/phase"
	if [[ -n ${RAW_TAG:-} && -f $LAB/hosts.tsv ]]; then
		drv "cd $(q "$DCAMP") && LAB_RESULTS=$(q "$DLAB") RP_CAMPAIGN_DIR=$(q "$DCAMP") $(q "$DGCP/rawcapture.sh") pull $(q "$RAW_TAG") $(q "$RAW_SINCE")" >/dev/null 2>&1 ||
			blocker "STOP: raw evidence of $RAW_TAG not pulled"
	fi
	be_delete_all || blocker "STOP: deleting the measured VMs failed; run 'run-paper.sh down'"
	echo "RUN-STOPPED: $1"
	exit 3
}

# cost_inr: estimate from gcp-vm-events.tsv (VM lifetimes) plus the driver.
cost_inr() {
	local ev="$LAB/gcp-vm-events.tsv" start
	start="$(cat "$RP_STATE/started" 2>/dev/null || date +%s)"
	awk -F'\t' -v now="$(date +%s)" -v p="$GCP_PRICE_VCPU_H_USD" -v pd="$GCP_PRICE_DRIVER_H_USD" \
		-v inr="$GCP_INR_PER_USD" -v st="$start" '
		$2 == "create" { t0[$3] = $1; cpu[$3] = $4 }
		$2 == "delete" && ($3 in t0) { usd += cpu[$3] * ($1 - t0[$3]) / 3600 * p; delete t0[$3] }
		END { for (n in t0) usd += cpu[n] * (now - t0[n]) / 3600 * p
			usd += (now - st) / 3600 * pd; printf "%d", usd * inr }' "$ev" 2>/dev/null || echo 0
}

# step <key> <kind> <command...>: once per key; up to 3 tries; every failure
# line (FAILED <id>: <why>, else the last output line) is an error of <kind>.
step() {
	local key="$1" kind="$2" try out rc msg c
	shift 2
	is_done "$key" && { gcp_log "step $key: done before, skipped"; return 0; }
	echo "$key" >"$RP_STATE/phase"
	if [[ $BACKEND == gcp ]]; then
		c="$(cost_inr)"
		((c <= GCP_COST_STOP_INR)) || stop_run "cost estimate $c INR is over GCP_COST_STOP_INR=$GCP_COST_STOP_INR"
	fi
	for try in 1 2 3; do
		gcp_log "step $key (try $try)"
		rc=0
		local t0
		t0="$(date -u +%FT%TZ)"
		out="$("$@" 2>&1)" || rc=$?
		printf '%s\n' "$out" >>"$RP_STATE/steps.log"
		printf '%s\t%s\t%s\t%s\n' "$key" "$t0" "$(date -u +%FT%TZ)" "$rc" >>"$RP_STATE/timeline.tsv"
		if ((rc == 0)); then
			mark_done "$key"
			LAST_ERR="" ERR_COUNT=0
			return 0
		fi
		if grep -q '^FAILED ' <<<"$out"; then
			while IFS= read -r msg; do note_error "$kind: $msg"; done < <(grep '^FAILED ' <<<"$out" | sed -E 's/^FAILED [^:]*: //')
		else
			note_error "$kind: $(tail -1 <<<"$out")"
		fi
	done
	stop_run "step $key failed 3 times (last: $(tail -1 <<<"$out"))"
}

# Backend actions.
be_create() {
	if [[ $BACKEND == local ]]; then
		is_done local.up && return 0
		UBU_LAB_N="${RP_LOCAL_N:-5}" "$LOCAL_LAB" up && mark_done local.up
	else
		"$GCP_DIR/vms.sh" create "$1" "$2"
	fi
}
be_ready() {
	if [[ $BACKEND == local ]]; then
		is_done local.scan && return 0
		UBU_LAB_N="${RP_LOCAL_N:-5}" UBU_LAB_SKIP="4 5 6 7 8" "$LOCAL_LAB" test && mark_done local.scan
	else
		"$GCP_DIR/vms.sh" wait "$1" "$2"
	fi
}
# local_cpus <set>: CPU quota per PC of the set on the local backend, submitter
# first (RP_LOCAL_CPUS_<set, - as _> overrides): the GCP shapes scaled to a
# 15-CPU host, the submitter at 2 so the peers carry the work.
local_cpus() {
	local v="RP_LOCAL_CPUS_${1//-/_}" n
	if [[ -n ${!v:-} ]]; then printf '%s\n' "${!v}"; return; fi
	case "$1" in
		smoke) echo "2 4 2" ;;
		uneven-small) echo "2 4 2 1" ;;
		uneven) echo "2 4 4 2 1" ;;
		even) echo "2 2 2 2" ;;
		scale-*) n="${1#scale-}"; printf '2%s\n' "$(printf ' 1%.0s' $(seq 1 "$n"))" ;;
		*) return 1 ;;
	esac
}

be_hosts() {
	if [[ $BACKEND == local ]]; then
		# scan.sh wrote hosts.tsv in the driver; the set is the first PCs.
		local n pcs have k=0 c
		local -a cpus=()
		n="$(vm_names_for "$1" | wc -l)"
		have="$(drv "awk -F'\t' '!/^#/ && NF >= 3 && \$1 ~ /^pc/' $(q "$DLAB/hosts.tsv") | wc -l")"
		if ((have < n)); then echo "FAILED local: set $1 needs $n PCs, the lab has $have (RP_LOCAL_N)"; return 1; fi
		read -r -a cpus <<<"$(local_cpus "$1")" || { echo "FAILED local: no CPU quota for set $1 (RP_LOCAL_CPUS_<set>)"; return 1; }
		# quota per container (docker update --cpus, cgroup cpu.max), logged
		for c in "${cpus[@]}"; do
			k=$((k + 1))
			"${RP_LOCAL_RT:-docker}" update --cpus "$c" "ubu$k" >/dev/null || { echo "FAILED local: cpu quota $c on ubu$k"; return 1; }
			drv "printf '%s\tpc%02d\tubu%d\tcpus=%s\n' $(q "$1") $((k - 1)) $k $c >>$(q "$DLAB/cpu-quota.tsv")"
		done
		pcs="$(seq -f 'pc%02g' 0 $((n - 1)) | paste -sd,)"
		# set labels as hosts.sh writes them; links: the zone-delay profiles
		# (netem delay stands in for the regions), cable for the smoke, lan
		# (+ cable at 16) for scale
		local label="$1" lp
		case "$1" in uneven-small | smoke) label=uneven ;; scale-*) label=scale ;; esac
		case "$1" in smoke) lp="cable:30" ;; scale-16) lp="${GCP_PROFILES[scale16]}" ;; scale-*) lp="${GCP_PROFILES[scale]}" ;; *) lp="${GCP_PROFILES[zone-delay]}" ;; esac
		drv "printf 'set\tpcs\tlayout\n%s\t%s\tlocal\n' $(q "$label") $(q "$pcs") >$(q "$DLAB/sets.tsv")"
		drv "printf 'profile\tdelay_ms\n' >$(q "$DLAB/profiles.tsv")"
		for pd in $lp; do
			drv "printf '%s\t%s\n' $(q "${pd%%:*}") $(q "${pd##*:}") >>$(q "$DLAB/profiles.tsv")"
		done
	else
		"$GCP_DIR/hosts.sh" "$1" "$2"
	fi
}
be_delete_peers() {
	[[ $BACKEND == local ]] && return 0
	local -a peers=()
	mapfile -t peers < <(vm_names_for "$1" | grep -v '^pp-pc00$')
	"$GCP_DIR/vms.sh" delete "${peers[@]}"
}
be_delete_all() {
	if [[ $BACKEND == local ]]; then return 0; fi
	"$GCP_DIR/vms.sh" delete --measured
}

# network_baseline <layout> <set>: per profile, shape every PC, record the
# SHAPE lines and network.sh's iperf3/ping table; a cap that does not hold is
# a blocker line, not a stop.
network_baseline() {
	local layout="$1" set_="$2" pd p d rate
	drv "cd $(q "$DCAMP") && export LAB_RESULTS=$(q "$DLAB") && source ./lib.sh && for pc in \$(awk -F'\t' '!/^#/ && NF >= 3 { print \$1 }' $(q "$DLAB/hosts.tsv")); do lab_ssh \$pc 'mkdir -p ~/pipedpeer-lab' && lab_rsync $(q "$DGCP/shape.sh") \$pc:pipedpeer-lab/shape.sh; done"
	for pd in ${GCP_PROFILES[$layout]}; do
		p="${pd%%:*}" d="${pd##*:}" rate="${GCP_RATE_MBIT[$p]}"
		# a PC whose shape apply fails fails the step: the baseline (and E23)
		# must not run on a link that is not the profile
		drv "cd $(q "$DCAMP") && export LAB_RESULTS=$(q "$DLAB") && source ./lib.sh && for pc in \$(awk -F'\t' '!/^#/ && NF >= 3 { print \$1 }' $(q "$DLAB/hosts.tsv")); do o=\$(lab_ssh \$pc 'sudo bash ~/pipedpeer-lab/shape.sh apply $p --delay-ms $d' 2>&1) || { echo \"FAILED \$pc: shape apply $p --delay-ms $d failed: \$(printf '%s' \"\$o\" | tail -1)\" >&2; exit 1; }; printf '%s %s\n' \$pc \"\$o\"; done >>$(q "$DLAB/shape-$layout-$set_.log") && ./network.sh && cp $(q "$DLAB/network.csv") $(q "$DLAB/network-$layout-$set_-$p.csv")" || return 1
		drv "cd $(q "$DCAMP") && export LAB_RESULTS=$(q "$DLAB") && source ./lib.sh && ips=\$(awk -F'\t' '!/^#/ && NF >= 3 { print \$2 }' $(q "$DLAB/hosts.tsv") | paste -sd' ') && mkdir -p $(q "$DLAB/raw/net-$layout-$set_-$p") && for pc in \$(awk -F'\t' '!/^#/ && NF >= 3 { print \$1 }' $(q "$DLAB/hosts.tsv")); do lab_ssh \$pc \"for ip in \$ips; do echo == \\\$ip \\\$(date -u +%FT%TZ); ping -c 10 -q \\\$ip; done\" >$(q "$DLAB/raw/net-$layout-$set_-$p")/\$pc-ping.txt 2>&1 </dev/null || lab_log \"ping matrix: \$pc failed\"; done"
		if [[ $rate != none ]]; then
			drv "awk -F, -v r=$rate 'NR > 1 && \$3 + 0 > r * 1.15 { print \$1, \$3 }' $(q "$DLAB/network-$layout-$set_-$p.csv")" |
				while read -r pc mbps; do blocker "SHAPE-NOT-HELD $layout $set_ $p: $pc measured $mbps Mbit/s over a $rate Mbit/s cap"; done
		fi
	done
	drv "cd $(q "$DCAMP") && export LAB_RESULTS=$(q "$DLAB") && source ./lib.sh && for pc in \$(awk -F'\t' '!/^#/ && NF >= 3 { print \$1 }' $(q "$DLAB/hosts.tsv")); do lab_ssh \$pc 'sudo bash ~/pipedpeer-lab/shape.sh clear' >/dev/null; done"
}

preflight_note() {
	local line
	drv "cd $(q "$DCAMP") && { ./preflight.sh >/dev/null 2>&1 || true; } && cp $(q "$DLAB/preflight.txt") $(q "$DLAB/preflight-$1.txt") && grep '^PREFLIGHT .* FAIL ' $(q "$DLAB/preflight.txt") || true" |
		while IFS= read -r line; do blocker "NOTE $1 $line"; done
}

# campaign_write <layouts> <sets>: $DLAB/e23-campaign.tsv, one row per E23 set
# block and link profile, labelled as hosts.sh labels sets.tsv (the local
# backend: layout local, the zone-delay profiles, as be_hosts writes them).
campaign_write() {
	local layout set_ label llabel pd prof rows pcs
	rows="$(printf 'layout\tset\tpcs\tprofile\tdelay_ms')"
	for layout in $1; do
		for set_ in $2; do
			label="$(gcp_set_label "$set_")" llabel="$(gcp_layout_label "$layout")"
			prof="${GCP_PROFILES[$layout]}"
			if [[ $BACKEND == local ]]; then
				prof="${GCP_PROFILES[zone-delay]}"
				pcs="$(local_cpus "$set_" | wc -w)" && pcs="$(seq -f 'pc%02g' 0 $((pcs - 1)) | paste -sd,)"
			else
				pcs="$(vm_names_for "$set_" | while read -r n; do vm_field "$n" 2; done | paste -sd,)"
			fi
			for pd in $prof; do rows+=$'\n'"$llabel"$'\t'"$label"$'\t'"$pcs"$'\t'"${pd%%:*}"$'\t'"${pd##*:}"; done
		done
	done
	mkdir -p "$RP_STATE"
	printf '%s\n' "$rows" >"$RP_STATE/e23-campaign.tsv"
}

# e23_args <mode>: e23.sh's flags. It takes its point list and repeats as
# flags only (E23_WORKLOADS in the environment is overwritten by e23.sh
# itself); RP_E23_ARGS adds flags for a rehearsal (e.g. "--workloads
# GT5_2,A821 --repeats 1"); the rehearsal's arm medians let the budget cut
# repeats on clear-cut points first.
e23_args() {
	local extra="${RP_E23_ARGS:-}"
	if [[ $1 == smoke ]]; then extra="--workloads $GCP_SMOKE_WORKLOADS --repeats 1"; fi
	local reh="${RP_E23_REHEARSAL:-$DREPO/docs/benchmarks/rehearsal-1b/e23-points.csv}"
	if drv "test -s $(q "$reh")"; then extra+=" --rehearsal $reh"; else gcp_log "e23: no rehearsal points file $reh; the repeat cut is skipped"; fi
	printf '%s\n' "$extra"
}
# e23_cap: E23's budget over the whole run (E23_BUDGET_H overrides config's)
e23_cap() { printf '%s\n' "${E23_BUDGET_H:-$GCP_E23_BUDGET_H}"; }

# campaign_push: the run's E23 campaign file onto the driver (or removed there)
campaign_push() {
	if [[ -s $RP_STATE/e23-campaign.tsv ]]; then
		drv "printf '%s\n' $(q "$(cat "$RP_STATE/e23-campaign.tsv")") >$(q "$DLAB/e23-campaign.tsv")"
	else
		drv "rm -f $(q "$DLAB/e23-campaign.tsv")"
	fi
}

e23_run() {
	local extra
	extra="$(e23_args "$1")"
	if ! drv "test -x $(q "$DCAMP/e23.sh")"; then echo "e23.sh is missing in the checkout"; return 1; fi
	campaign_push
	if ! drv "grep -q E23_RAY_GUARD $(q "$DCAMP/e23.sh")"; then
		blocker "NOTE e23.sh does not read E23_RAY_GUARD: no Ray watchdog for this run"
	fi
	drv "cd $(q "$DCAMP") && E23_BUDGET_H=$(q "$(e23_cap)") E23_RAY_GUARD=$(q "$DGCP/raywatch.sh") LAB_RESULTS=$(q "$DLAB") ./e23.sh $extra"
}

# plan_driver: after calibrate (sizes.env measured on pc00), e23.sh and e24.sh
# --estimate on the driver replace config's E23/E24 hours: $GCP_PLAN_BLOCKS
# and plan.txt. Never fatal: a failed estimate leaves config's plan (NOTE).
# pc00's backstop was fixed when it was created; a plan that outgrows it, or a
# cost over GCP_COST_STOP_INR, is a NOTE.
plan_driver() {
	local out o24 rc=0 rc24=0 tl tot have
	campaign_push
	out="$(drv "cd $(q "$DCAMP") && E23_BUDGET_H=$(q "$(e23_cap)") LAB_RESULTS=$(q "$DLAB") ./e23.sh --estimate $(e23_args run)" 2>&1)" || rc=$?
	if ((rc != 0)); then
		blocker "NOTE estimate: e23.sh --estimate failed (exit $rc), the plan stays config's: $(tail -1 <<<"$out")"
		return 0
	fi
	if [[ -n ${GCP_SCALE_NS// /} ]]; then
		o24="$(drv "cd $(q "$DCAMP") && E24_NS=$(q "$GCP_SCALE_NS") LAB_RESULTS=$(q "$DLAB") ./e24.sh --estimate ${RP_E24_ARGS:-}" 2>&1)" || rc24=$?
		((rc24 == 0)) || blocker "NOTE estimate: e24.sh --estimate failed (exit $rc24), E24 stays config's: $(tail -1 <<<"$o24")"
		((rc24 != 0)) || out+=$'\n'"$o24"
	fi
	printf '%s\n' "$out" >"$RP_STATE/plan-driver.txt"
	cp "$RP_STATE/plan-driver.txt" "$LAB/plan-driver.txt" || gcp_log "estimate: could not copy the driver's plan into $LAB"
	awk '
		/^E23-BLOCK / { for (i = 5; i <= NF; i++) { if ($i ~ /^hours=/) h = substr($i, 7); if ($i ~ /^runs=/) r = substr($i, 6) }
			printf "%s\t%s\t%s\n", $2, $3, h; runs += r; nb++ }
		/^E23-ABLATION / { for (i = 1; i <= NF; i++) if ($i ~ /^\+[0-9.]+$/) abl = substr($i, 2) }
		/^E23-FEAT-ESTIMATE / { for (i = 1; i <= NF; i++) if ($i ~ /^hours=/) feat = substr($i, 7) }
		/^E24-ESTIMATE / { for (i = 1; i <= NF; i++) { if ($i ~ /^hours=/) e24 = substr($i, 7); if ($i ~ /^runs=/) r24 = substr($i, 6) } }
		END { if (abl != "") printf "_ablation\t-\t%s\n", abl
			if (feat != "") printf "_feat\t-\t%s\n", feat
			if (e24 != "") printf "_e24\t-\t%s\n", e24
			if (nb) printf "_runs\t-\t%d\n", runs + r24 }' <<<"$out" >"$GCP_PLAN_BLOCKS.tmp"
	mv "$GCP_PLAN_BLOCKS.tmp" "$GCP_PLAN_BLOCKS"
	plan_write run
	tl="$(grep '^PLAN-TOTAL ' "$RP_STATE/plan.txt")"
	gcp_log "estimate: $tl"
	tot="$(sed -n 's/.* hours=\([0-9.]*\) .*/\1/p' <<<"$tl")"
	if [[ $BACKEND == gcp && -s $LAB/gcp-vm-backstops.tsv ]]; then
		have="$(awk -F'\t' '$2 == "pp-pc00" { h = $4 } END { print h }' "$LAB/gcp-vm-backstops.tsv")"
		if [[ -n $have ]] && _fgt "$(_fl "$tot * (100 + $GCP_BACKSTOP_MARGIN_PCT) / 100")" "$have"; then
			blocker "NOTE BACKSTOP pc00 was created with --max-run-duration=${have}h, the driver's plan is $tot h: GCP deletes pc00 before the run ends unless the plan shrinks"
		fi
	fi
	local inr
	inr="$(sed -n 's/.* inr=\([0-9]*\) .*/\1/p' <<<"$tl")"
	if [[ -n $inr ]] && ((inr > GCP_COST_STOP_INR)); then
		blocker "NOTE COST the driver's plan costs about $inr INR, over GCP_COST_STOP_INR=$GCP_COST_STOP_INR: the run stops before its end"
	fi
	return 0
}

# plan_write <mode>: $RP_STATE/plan.txt, the plan status and the backstops read
plan_write() {
	local src="config.sh estimates"
	[[ -s ${GCP_PLAN_BLOCKS:-} ]] && src="driver estimate (e23.sh/e24.sh --estimate after calibrate)"
	{ echo "# PLAN source: $src; written $(date -u +%FT%TZ)"; gcp_plan "$1"; } >"$RP_STATE/plan.txt.tmp"
	mv "$RP_STATE/plan.txt.tmp" "$RP_STATE/plan.txt"
}

# block_planned <layout> <set>: false only when the driver's plan has E23
# blocks and none of them is this one (every point of it cut by the budget)
block_planned() {
	_plan_has_blocks || return 0
	_fgt "$(gcp_e23_hours "$1" "$2")" 0
}

# overhead_note <mode>: interception start-up and per-run overhead on pc00
# while it is otherwise idle (overhead.sh; raw output under $LAB/raw/overhead).
# Never fatal: a failure is a NOTE and the run goes on. The smoke runs a short
# version to prove the path.
overhead_note() {
	local args="--repeat 40" out rc=0
	[[ $1 == smoke ]] && args="--repeat 3 --warmup 1 --rounds 2 --cold 1"
	args="${RP_OVERHEAD_ARGS:-$args}"
	out="$(drv "cd $(q "$DCAMP") && LAB_RESULTS=$(q "$DLAB") ./overhead.sh $args" 2>&1)" || rc=$?
	if ((rc != 0)); then
		blocker "NOTE overhead: overhead.sh $args exited $rc, the run goes on: $(tail -1 <<<"$out")"
	fi
	return 0
}

# set_block <mode> <layout> <set> <e23|e24> <first 0|1> <delete|keep>: one
# machine set from creation to raw evidence; every step resumable.
set_block() {
	local mode="$1" layout="$2" set_="$3" exp="$4" first="$5" del="$6" k n pkey
	k="$mode.$layout.$set_"
	n="$(vm_names_for "$set_" | wc -l)"
	pkey="$layout"
	[[ $set_ == scale-16 ]] && pkey=scale16
	step "$k.create" create be_create "$set_" "$layout"
	step "$k.ready" ready be_ready "$set_" "$layout"
	step "$k.hosts" hosts be_hosts "$set_" "$layout"
	RAW_TAG="$k" RAW_SINCE="$(cat "$RP_STATE/since-$k" 2>/dev/null || date +%s | tee "$RP_STATE/since-$k")"
	step "$k.inventory" inventory drv "cd $(q "$DCAMP") && ./inventory.sh && ./clocks.sh"
	step "$k.install" install drv "cd $(q "$DCAMP") && PP_BINARY=$(q "$DREPO/bin/pipedpeer") ./install.sh dev"
	# workload files into each PC's work dir (calibrate and every run need them)
	step "$k.stage" stage drv "cd $(q "$DCAMP") && ./stage.sh"
	# preflight: recorded, never fatal (a 4 GB peer is under its 4 GiB worker
	# line); each FAIL line is a NOTE in BLOCKERS.md
	step "$k.preflight" preflight preflight_note "$k"
	step "once.pins" pins drv "cd $(q "$DCAMP") && ./pins.sh"
	step "$k.venv" venv drv "cd $(q "$DCAMP") && ./venv.sh"
	# facts after install and venv, so pipedpeer, the venv and nix are there to report
	step "$k.facts" facts drv "cd $(q "$DCAMP") && LAB_RESULTS=$(q "$DLAB") RP_CAMPAIGN_DIR=$(q "$DCAMP") $(q "$DGCP/rawcapture.sh") facts $(q "$k")"
	step "once.calibrate" calibrate drv "cd $(q "$DCAMP") && ./calibrate.sh"
	if [[ $mode == run ]]; then step "run.estimate" estimate plan_driver; fi
	step "$k.network" network network_baseline "$pkey" "$set_"
	step "$k.sampler" sampler drv "cd $(q "$DCAMP") && LAB_RESULTS=$(q "$DLAB") RP_CAMPAIGN_DIR=$(q "$DCAMP") $(q "$DGCP/rawcapture.sh") sampler-start $(q "$k")"
	if ((first)); then step "$k.e5" e5 drv "cd $(q "$DCAMP") && ./e5.sh --n $n"; fi
	# once per smoke/run, in its first E23 block: pc00 is idle until E23 starts
	if [[ $exp == e23 ]]; then step "$mode.overhead" overhead overhead_note "$mode"; fi
	if [[ $exp == e24 ]]; then
		step "$k.e24" e24 e24_run "$((n - 1))"
	else
		step "$k.e23" e23 e23_run "$mode"
	fi
	step "$k.raw" raw drv "cd $(q "$DCAMP") && LAB_RESULTS=$(q "$DLAB") RP_CAMPAIGN_DIR=$(q "$DCAMP") $(q "$DGCP/rawcapture.sh") pull $(q "$k") $RAW_SINCE"
	if [[ $del == delete ]]; then step "$k.delete" delete be_delete_peers "$set_"; fi
	RAW_TAG=""
}

# e24_run <n_peers>: E24 (scale) on the current set; e24.sh reads sets.tsv,
# profiles.tsv and E24_N_PEERS, and wraps Ray runs with E23_RAY_GUARD.
e24_run() {
	if ! drv "test -x $(q "$DCAMP/e24.sh")"; then echo "e24.sh is missing in the checkout"; return 1; fi
	drv "cd $(q "$DCAMP") && E24_N_PEERS=$1 E23_RAY_GUARD=$(q "$DGCP/raywatch.sh") LAB_RESULTS=$(q "$DLAB") ./e24.sh ${RP_E24_ARGS:-}"
}

inner() {
	local mode="$1" layouts sets first layout set_ n
	export RP_PID=$$
	mkdir -p "$RP_STATE" "$LAB"
	[[ -f $RP_STATE/started ]] || date +%s >"$RP_STATE/started"
	rm -f "$RP_STATE/finished"
	if [[ $BACKEND == gcp ]]; then
		export GCP_DRIVER_IP="${GCP_DRIVER_IP:-$(hostname -I | awk '{ print $1 }')}"
		export GCP_LABPC_SHA256="${GCP_LABPC_SHA256:-$(sha256sum "$LAB/serve/lab-pc.sh" | cut -d' ' -f1)}"
	fi
	if [[ $mode == smoke ]]; then layouts=smoke sets=smoke; else layouts="$GCP_LAYOUTS" sets="$GCP_SETS"; fi
	# E23's budget covers every set block of the run: the campaign file is kept
	# in RP_STATE (the driver may not exist yet) and copied before each e23;
	# the smoke is one block and has none
	if [[ $mode == run ]]; then campaign_write "$layouts" "$sets"; else rm -f "$RP_STATE/e23-campaign.tsv"; fi
	# the plan (status, ETA, every VM's backstop): config's until the driver's
	# estimate after calibrate replaces it
	export GCP_PLAN_BLOCKS="$RP_STATE/plan-blocks.tsv"
	[[ $mode == run ]] || rm -f "$GCP_PLAN_BLOCKS"
	plan_write "$mode"
	gcp_log "plan: $(grep '^PLAN-TOTAL ' "$RP_STATE/plan.txt")"
	for layout in $layouts; do
		first=1
		for set_ in $sets; do
			if [[ $mode == run ]] && ! block_planned "$layout" "$set_"; then
				if ! is_done "skip.$layout.$set_"; then
					blocker "NOTE $layout $set_: no E23 point left in the driver's plan (all cut by the E23 budget); set block skipped, no VMs"
					mark_done "skip.$layout.$set_"
				fi
				continue
			fi
			set_block "$mode" "$layout" "$set_" e23 "$first" delete
			first=0
		done
	done
	# E24 scale: pc00 + N peers, N grown in place (only the extra peers are
	# created); the peers are deleted with everything at the end.
	if [[ $mode == run ]]; then
		for n in $GCP_SCALE_NS; do set_block run scale "scale-$n" e24 0 keep; done
	fi
	step "$mode.end.delete" delete be_delete_all
	echo "FINISHED $mode" >"$RP_STATE/phase"
	date -Is >"$RP_STATE/finished"
	echo "RUN-DONE $mode"
}

status_inner() {
	local done_ total start now eta phase tl tot el
	phase="$(cat "$RP_STATE/phase" 2>/dev/null || echo "not started")"
	echo "PHASE $phase"
	if [[ $BACKEND == gcp ]]; then
		echo "UNIT $UNIT $(systemctl --user is-active "$UNIT" 2>/dev/null || true)"
	fi
	# the plan the run wrote (config's, then the driver's estimate after
	# calibrate): total hours and its parts; the ETA is the plan minus the time
	# since the start
	tl="$(grep '^PLAN-TOTAL ' "$RP_STATE/plan.txt" 2>/dev/null || true)"
	pv() { sed -n "s/.* $1=\([^ ]*\).*/\1/p" <<<"$tl"; }
	if [[ -n $tl ]]; then
		tot="$(pv hours)"
		echo "PLAN total=$tot h: E5 $(pv e5) + E23 $(pv e23) (incl. ablation $(pv ablation), extras $(pv feat)) + E24 $(pv e24) + setup $(pv setup) + once $(pv once) h; about USD $(pv usd) / INR $(pv inr); $(sed -n 's/^# PLAN source: \([^;]*\);.*/\1/p' "$RP_STATE/plan.txt")"
	else
		echo "PLAN none yet (run-paper.sh estimate prints config's)"
	fi
	done_="$(grep -c '"run_id"' "$LAB/runs.jsonl" 2>/dev/null || true)"
	total="$(awk -F'\t' '$1 == "_runs" { print $3 }' "${GCP_PLAN_BLOCKS:-$RP_STATE/plan-blocks.tsv}" 2>/dev/null || true)"
	start="$(cat "$RP_STATE/started" 2>/dev/null || date +%s)"
	now="$(date +%s)"
	el="$(_fl "($now - $start) / 3600")"
	if [[ -f $RP_STATE/finished ]]; then
		eta="0 h (finished)"
	elif [[ -n ${tot:-} ]]; then
		eta="$(awk -v t="$tot" -v e="$el" 'BEGIN { r = t - e; if (r < 0) r = 0; printf "%.1f", r }') h (plan $tot h, $el h elapsed)"
	else
		eta="unknown"
	fi
	echo "RUNS done=${done_:-0} total=${total:-?} ETA=$eta"
	echo "LAST-ERROR $(tail -1 "$RP_STATE/errors.log" 2>/dev/null || echo none)"
	local stalls nb
	stalls="$(grep -c RAY-STALL "$LAB/BLOCKERS.md" 2>/dev/null || true)"
	nb="$(grep -c . "$LAB/BLOCKERS.md" 2>/dev/null || true)"
	echo "RAY $(cat "$LAB/raywatch.state" 2>/dev/null || echo "not checked yet") stalls=${stalls:-0}"
	echo "BLOCKERS ${nb:-0} lines; last: $(tail -1 "$LAB/BLOCKERS.md" 2>/dev/null || echo none)"
	[[ $BACKEND == gcp ]] && echo "COST about $(cost_inr) INR so far (estimate; stop at $GCP_COST_STOP_INR)"
	return 0
}

# pack_inner: one tarball of results/lab plus a lab bundle collected for this
# fetch into a fresh folder (collect.sh refuses a non-empty one, so a second
# fetch reusing the folder packed no bundle); in the tarball it is lab-bundle/.
# Repeatable: each fetch writes its own tarball.
pack_inner() {
	local out stamp broot bundle
	stamp="$(date +%Y%m%d-%H%M%S)"
	{ echo "cost_estimate_inr $(cost_inr)"; echo "price_vcpu_h_usd $GCP_PRICE_VCPU_H_USD inr_per_usd $GCP_INR_PER_USD"; echo "written_utc $(date -u +%FT%TZ)"; } >"$LAB/cost-estimate.txt"
	mkdir -p "$LAB/raw" "$RP_STATE"
	if [[ $BACKEND == gcp ]]; then
		journalctl --user -u "$UNIT" -u pp-serve -o short-iso-precise --no-pager 2>/dev/null | gzip >"$LAB/raw/driver-journal.txt.gz" ||
			gcp_log "pack: driver journal not readable"
	fi
	cp "$RP_STATE/timeline.tsv" "$LAB/raw/timeline-utc.tsv" 2>/dev/null || gcp_log "pack: no step timeline yet"
	cp "$RP_STATE/plan.txt" "$LAB/plan.txt" 2>/dev/null || gcp_log "pack: no plan yet"
	broot="$HOME/Documents/pipedpeer"
	mkdir -p "$broot"
	bundle="$(mktemp -d "$broot/lab-bundle-$stamp.XXXX")"
	local -a extra=()
	if (cd "$CAMP" && ./collect.sh --to "$bundle") >"$RP_STATE/collect.log" 2>&1; then
		extra=(--transform "s,^$(basename "$bundle"),lab-bundle," -C "$broot" "$(basename "$bundle")")
	else
		blocker "collect.sh failed (see gcp-run/collect.log); packing results/lab without the bundle (partial folder left at $bundle)"
	fi
	out="$(mktemp --suffix=.tar.gz "$HOME/pp-results-$stamp-XXXX")"
	tar czf "$out" -C "$(dirname "$LAB")" "$(basename "$LAB")" "${extra[@]}"
	echo "PACKED $out"
}

# --- Cloud Shell side -----------------------------------------------------

cmd_up() {
	[[ -n $GCP_PIN_COMMIT ]] || die "GCP_PIN_COMMIT is empty in config.sh: the commit to measure is not set"
	local proj sa
	proj="${GCP_PROJECT:-$(gcloud config get project)}"
	sa="$GCP_DRIVER_SA@$proj.iam.gserviceaccount.com"
	gc services enable compute.googleapis.com iam.googleapis.com iap.googleapis.com
	"$GCP_DIR/net.sh" up
	if ! gcloud iam service-accounts list --format="value(email)" | grep -qxF "$sa"; then
		gc iam service-accounts create "$GCP_DRIVER_SA" --display-name="pipedpeer lab driver"
	fi
	gc projects add-iam-policy-binding "$proj" --member="serviceAccount:$sa" --role="$GCP_DRIVER_ROLE" --condition=None >/dev/null
	if ! gcp_instances | awk -F'\t' -v n="$GCP_DRIVER" '$1 == n { f = 1 } END { exit !f }'; then
		gc compute instances create "$GCP_DRIVER" --zone="$GCP_ZONE_CENTRAL" --machine-type="$GCP_DRIVER_TYPE" \
			--subnet="$GCP_NET-us-central1" --no-address \
			--image-family="$GCP_IMAGE_FAMILY" --image-project="$GCP_IMAGE_PROJECT" \
			--boot-disk-size="${GCP_DISK_GB}GB" --boot-disk-type="$GCP_DISK_TYPE" \
			--max-run-duration="$GCP_DRIVER_MAX_RUN" --instance-termination-action=DELETE \
			--service-account="$sa" --scopes=cloud-platform --labels=pp-lab=driver
	fi
	local tries=0
	until drv "true" >/dev/null 2>&1; do
		tries=$((tries + 1))
		((tries < 20)) || die "cannot ssh to $GCP_DRIVER through IAP after 20 tries"
		sleep 15
	done
	if [[ -n ${GCP_BUNDLE:-} ]]; then
		gc compute scp --zone="$GCP_ZONE_CENTRAL" --tunnel-through-iap --quiet "$GCP_BUNDLE" "$GCP_DRIVER:pipedpeer.bundle"
	fi
	drv "set -e; sudo apt-get update -qq; sudo apt-get install -y -qq git >/dev/null
if [ ! -d ~/Pipedpeer/.git ]; then
  if [ -f ~/pipedpeer.bundle ]; then git clone -q ~/pipedpeer.bundle ~/Pipedpeer; else git clone -q --branch $(q "$GCP_REPO_BRANCH") $(q "$GCP_REPO_URL") ~/Pipedpeer; fi
fi
cd ~/Pipedpeer
if [ -f ~/pipedpeer.bundle ]; then git fetch -q ~/pipedpeer.bundle; else git fetch -q origin $(q "$GCP_REPO_BRANCH"); fi
git checkout -q --detach $(q "$GCP_PIN_COMMIT")
bash scripts/campaign/gcp/driver-setup.sh"
	echo "UP-OK driver=$GCP_DRIVER commit=$GCP_PIN_COMMIT"
}

cmd_start() {
	local mode="$1"
	echo "Plan before the start (config.sh estimates; status shows the driver's own after calibrate):"
	gcp_plan "$mode" | sed 's/^/  /'
	if [[ $BACKEND == local ]]; then inner "$mode"; return; fi
	local envs
	envs="--setenv=GCP_LAYOUTS=$(q "$GCP_LAYOUTS") --setenv=GCP_SETS=$(q "$GCP_SETS") --setenv=GCP_SCALE_NS=$(q "$GCP_SCALE_NS") --setenv=GCP_E23_BUDGET_H=$(q "$GCP_E23_BUDGET_H") --setenv=GCP_PIN_COMMIT=$(q "$GCP_PIN_COMMIT") --setenv=GCP_ZONE_CENTRAL=$GCP_ZONE_CENTRAL --setenv=GCP_ZONE_EAST=$GCP_ZONE_EAST --setenv=GCP_ZONE_WEST=$GCP_ZONE_WEST --setenv=RP_ON_DRIVER=1 --setenv=LAB_INHIBITED=1"
	drv "if systemctl --user is-active -q $UNIT; then echo ALREADY-RUNNING; exit 0; fi
systemctl --user reset-failed $UNIT 2>/dev/null || true
systemd-run --user --unit=$UNIT --collect $envs bash \$HOME/Pipedpeer/scripts/campaign/gcp/run-paper.sh _inner $mode && echo STARTED $mode"
	echo "Check progress with: bash scripts/campaign/gcp/run-paper.sh status"
}

cmd_fetch() {
	if [[ $BACKEND == local ]]; then
		# the runs live in the driver container's volume: copy them out first
		mkdir -p "$LAB"
		"${RP_LOCAL_RT:-docker}" cp "${RP_LOCAL_DRV:-ubudrv}:$DLAB/." "$LAB/" || die "local fetch: copying $DLAB out of the driver container failed"
		pack_inner
		return
	fi
	local line path
	line="$(drv "RP_ON_DRIVER=1 bash \$HOME/Pipedpeer/scripts/campaign/gcp/run-paper.sh _pack" | grep '^PACKED ' | tail -1)"
	path="${line#PACKED }"
	[[ -n $path ]] || die "the driver did not pack a tarball"
	gc compute scp --zone="$GCP_ZONE_CENTRAL" --tunnel-through-iap --quiet "$GCP_DRIVER:$path" .
	echo "FETCHED $(basename "$path")"
	echo "cloudshell download $(basename "$path")"
}

cmd_down() {
	if [[ $BACKEND == local ]]; then "$LOCAL_LAB" down; return; fi
	local proj sa
	proj="${GCP_PROJECT:-$(gcloud config get project)}"
	sa="$GCP_DRIVER_SA@$proj.iam.gserviceaccount.com"
	if gcp_instances | awk -F'\t' -v n="$GCP_DRIVER" '$1 == n { f = 1 } END { exit !f }'; then
		drv "systemctl --user stop $UNIT pp-serve 2>/dev/null; true" ||
			gcp_log "down: could not stop the run on the driver (deleting it anyway)"
	fi
	"$GCP_DIR/vms.sh" delete --measured
	gcp_instances | while IFS=$'\t' read -r name zone _ _; do
		[[ $name == "$GCP_DRIVER" ]] && gc compute instances delete "$name" --zone="$zone" --quiet </dev/null
	done
	"$GCP_DIR/net.sh" down
	if gcloud iam service-accounts list --format="value(email)" | grep -qxF "$sa"; then
		gc projects remove-iam-policy-binding "$proj" --member="serviceAccount:$sa" --role="$GCP_DRIVER_ROLE" --condition=None >/dev/null ||
			gcp_log "down: role binding for $sa already gone"
		gc iam service-accounts delete "$sa" --quiet
	fi
	echo "DOWN-OK (now run: bash scripts/campaign/gcp/run-paper.sh nothing-left)"
}

case "${1:-}" in
	quota)
		if [[ $BACKEND == local ]]; then echo "QUOTA OK (local backend: no cloud quota)"; exit 0; fi
		exec "$GCP_DIR/quota.sh" ;;
	up)
		# the lab of RP_LOCAL_N PCs the run's create step expects (marked done)
		if [[ $BACKEND == local ]]; then be_create local local; exit; fi
		cmd_up ;;
	smoke) cmd_start smoke ;;
	run) cmd_start run ;;
	estimate) gcp_plan "${2:-run}" ;;
	status)
		if [[ $BACKEND == local || ${RP_ON_DRIVER:-0} == 1 ]]; then status_inner
		else drv "RP_ON_DRIVER=1 bash \$HOME/Pipedpeer/scripts/campaign/gcp/run-paper.sh _status"; fi ;;
	fetch) cmd_fetch ;;
	down) cmd_down ;;
	nothing-left)
		if [[ $BACKEND == local ]]; then echo "NOTHING-LEFT (local backend: nothing in a cloud)"; exit 0; fi
		exec "$GCP_DIR/nothing-left.sh" ;;
	_inner) inner "${2:?_inner smoke|run}" ;;
	_status) status_inner ;;
	_pack) pack_inner ;;
	-h | --help | help) usage ;;
	*) usage >&2; exit 1 ;;
esac
