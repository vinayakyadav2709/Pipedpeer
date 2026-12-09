#!/usr/bin/env bash
# run-paper.sh: the paper's GCP measurements, start to teardown. Run from a
# checkout in Cloud Shell. Every subcommand returns within about a minute:
# the run and the smoke run on the driver VM under systemd --user (closing the
# browser does not stop them); up, fetch and down run as a background job in
# Cloud Shell with their own log, and 'wait <job>' reports on it.
#
#   quota         read-only: OK/LOW per quota metric with the need; exit 2 if LOW
#   up            job: network, driver VM (repo at GCP_PIN_COMMIT), driver tools
#                 (set up on the driver under systemd, resumable), serve.sh
#   wait <job> [s]  up|fetch|down: the job's new log lines for up to s seconds
#                 (default 80); last line JOB <job> DONE (exit 0), FAILED (1) or
#                 RUNNING (4: call again)
#   smoke         pc00 + 2 peers in two regions, cable, GT50_10 x all arms x 1, E5
#                 once; its results, calibration and state live in results/lab-smoke,
#                 apart from the run's results/lab
#   clear-smoke   stop the smoke if it still runs and delete every measured VM;
#                 refused once the run has started
#   run           every layout x set: create VMs, LAB-PC wait, install, venv,
#                 calibrate, network baseline per profile, E5 once per layout, E23,
#                 delete the set's VMs; then E24 scale: pc00 + N peers (N in
#                 GCP_SCALE_NS, grown in place); resumable (a finished step is never redone).
#                 Refused (exit 3) while the smoke still runs (SMOKE-STILL-RUNNING) or,
#                 before its first start, while a measured VM it did not create is up
#                 (LEFTOVER-VMS); both name the clean-up command (clear-smoke)
#   estimate      offline: the plan per set block and in total (E5, E23 with its
#                 ablation and extras, E24, setup), USD/INR and the backstops
#   status        one screen: phase, plan, runs done/total, ETA, last error, Ray,
#                 cost, the driver's and pc00's time left, WARNING lines
#   fetch         job: collect.sh + one tarball of every result so far on the
#                 driver (the run goes on), copied to Cloud Shell (RP_FETCH_DIR,
#                 default ~/pp-results), size and sha256 checked; older copies
#                 removed on both sides; safe to repeat at any time
#   down          job: every VM, the driver, NATs, routers, firewall rules,
#                 subnets, VPC, the driver's service account
#   nothing-left  exit 0 only when nothing these scripts create remains
#   set NAME=VALUE  one setting (GCP_SETS, GCP_LAYOUTS, GCP_SCALE_NS, GCP_BUNDLE,
#                 GCP_PROJECT, zones, GCP_COST_STOP_INR) into ~/.pipedpeer-gcp.env,
#                 which every later call reads; settings prints them
#
# Before any cloud call the login is checked (AUTHORIZE) and, when the
# settings name GCP_PROJECT, gcloud's project must be it (WRONG-PROJECT).
#
# Guard rails: the same error 3 times in a row (or the cost estimate above
# GCP_COST_STOP_INR) stops the run, writes $LAB/BLOCKERS.md and deletes the
# measured VMs; the driver stays for fetch. A failed step is retried after
# RP_RETRY_BASE_S x try (create/ready: RP_RETRY_CREATE_S x try), and the cost
# estimate is also checked every RP_COST_POLL_S during a step. Every VM is created with
# --max-run-duration of its planned hours + 50 % (pc00: the whole run). After
# calibrate the driver's own E23/E24 estimate replaces config's plan, and a set
# block left with no E23 point is skipped. RUN_PAPER_BACKEND=local runs the
# same steps on test-ubuntu-lab.sh containers and never calls gcloud.
set -euo pipefail
GCP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="${REPO:-$(git -C "$GCP_DIR" rev-parse --show-toplevel)}"
# The settings file (run-paper.sh set): read by every call, so a setting made
# once holds in every later shell. Exported: vms.sh and net.sh read config too.
RP_ENV_FILE="${RP_ENV_FILE:-$HOME/.pipedpeer-gcp.env}"
RP_SETTINGS="GCP_PROJECT GCP_LAYOUTS GCP_SETS GCP_SCALE_NS GCP_BUNDLE GCP_ZONE_CENTRAL GCP_ZONE_EAST GCP_ZONE_WEST GCP_DRIVER_ZONE GCP_COST_STOP_INR"
if [[ -f $RP_ENV_FILE ]]; then
	set -a
	# shellcheck source=/dev/null
	source "$RP_ENV_FILE"
	set +a
fi
# shellcheck source=scripts/campaign/gcp/common.sh
source "$GCP_DIR/common.sh"
BACKEND="${RUN_PAPER_BACKEND:-gcp}"
CAMP="${RP_CAMPAIGN_DIR:-$REPO/scripts/campaign}"
UNIT=pp-paper-run
# Cloud Shell side: background jobs (up, fetch, down), their logs, the notes
JOBS="${RP_JOBS_DIR:-$HOME/pp-gcp}"

# Two result trees that never mix: the run's (results/lab) and the smoke's
# (results/lab-smoke), each with its own state (done steps, calibration,
# start time, plan). use_tree run|smoke points LAB, RP_STATE, DLAB at one.
LAB_RUN="${LAB_RESULTS:-$REPO/results/lab}"
LAB_SMOKE="$LAB_RUN-smoke"
STATE_RUN="${RP_STATE:-$LAB_RUN/gcp-run}"
if [[ -n ${RP_STATE:-} ]]; then STATE_SMOKE="$RP_STATE-smoke"; else STATE_SMOKE="$LAB_SMOKE/gcp-run"; fi

# Driver-side paths: on GCP the driver is where the inner run executes; on the
# local backend the driver is the ubudrv container.
if [[ $BACKEND == local ]]; then
	DCAMP="${RP_LOCAL_CAMP:-/repo/scripts/campaign}"
	DLAB_RUN="${RP_LOCAL_LAB_RESULTS:-/lab-results}"
	DREPO="$(dirname "$(dirname "$DCAMP")")"
	LOCAL_LAB="${RP_LOCAL_LAB:-$REPO/scripts/campaign/test-ubuntu-lab.sh}"
	read -r -a LOCAL_EXEC <<<"${RP_LOCAL_EXEC:-docker exec -i ubudrv bash -c}"
else
	DCAMP="$CAMP" DLAB_RUN="$LAB_RUN" DREPO="$REPO"
fi
if [[ $BACKEND == local ]]; then DGCP="${RP_LOCAL_GCP:-$DCAMP/gcp}"; else DGCP="$GCP_DIR"; fi

use_tree() {
	TREE="$1"
	if [[ $1 == smoke ]]; then
		LAB="$LAB_SMOKE" RP_STATE="$STATE_SMOKE" DLAB="$DLAB_RUN-smoke"
	else
		LAB="$LAB_RUN" RP_STATE="$STATE_RUN" DLAB="$DLAB_RUN"
	fi
	export LAB_RESULTS="$LAB"
}
# active_tree: the run's once it has started, else the smoke's once that has
active_tree() {
	if [[ -f $STATE_RUN/started ]]; then echo run
	elif [[ -f $STATE_SMOKE/started ]]; then echo smoke
	else echo run; fi
}
use_tree run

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
		gcloud compute ssh "$GCP_DRIVER" --zone="$GCP_DRIVER_ZONE" --tunnel-through-iap --quiet --command="$1" </dev/null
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

# kill_tree <pid>: the process and everything under it
kill_tree() {
	local c
	for c in $(pgrep -P "$1" 2>/dev/null); do kill_tree "$c"; done
	kill -TERM "$1" 2>/dev/null || true
}
# cost_watch: the cost estimate every RP_COST_POLL_S while a step runs (an
# E23 block runs for hours); over GCP_COST_STOP_INR it marks cost-over and
# sends TERM to the run, whose trap stops it (on_term)
cost_watch() {
	local c
	while sleep "${RP_COST_POLL_S:-600}"; do
		kill -0 "$RP_PID" 2>/dev/null || return 0
		c="$(cost_inr)"
		if ((c > GCP_COST_STOP_INR)); then
			echo "$c" >"$RP_STATE/cost-over"
			gcp_log "cost watch: estimate $c INR is over GCP_COST_STOP_INR=$GCP_COST_STOP_INR; stopping the run"
			kill -TERM "$RP_PID"
			return 0
		fi
	done
}
on_term() {
	[[ -n ${STEP_CHILD:-} ]] && kill_tree "$STEP_CHILD"
	if [[ -s $RP_STATE/cost-over ]]; then
		stop_run "cost estimate $(cat "$RP_STATE/cost-over") INR is over GCP_COST_STOP_INR=$GCP_COST_STOP_INR (cost watch, during a step)"
	fi
	gcp_log "run: TERM received; stopping (a later 'run' resumes)"
	exit 143
}

# cost_inr: estimate in INR of everything so far: each measured VM's life
# (the run's and the smoke's events) at its vCPU price plus the per VM-hour
# disk/NAT extras, and the driver since GCP started it (not since the run
# started) at its price plus the extras. The bill stays the truth.
cost_inr() {
	local ds f
	local -a evs=()
	for f in "$LAB_RUN/gcp-vm-events.tsv" "$LAB_SMOKE/gcp-vm-events.tsv"; do [[ -s $f ]] && evs+=("$f"); done
	((${#evs[@]})) || evs=(/dev/null)
	ds="$(driver_start_cached)"
	awk -F'\t' -v now="$(date +%s)" -v p="$GCP_PRICE_VCPU_H_USD" -v pd="$GCP_PRICE_DRIVER_H_USD" \
		-v px="$GCP_PRICE_VM_EXTRA_H_USD" -v inr="$GCP_INR_PER_USD" -v ds="$ds" '
		{ k = FILENAME SUBSEP $3 }
		$2 == "create" { t0[k] = $1; cpu[k] = $4 }
		$2 == "delete" && (k in t0) { usd += (cpu[k] * p + px) * ($1 - t0[k]) / 3600; delete t0[k] }
		END { for (k in t0) usd += (cpu[k] * p + px) * (now - t0[k]) / 3600
			if (ds != "") usd += (now - ds) / 3600 * (pd + px); printf "%d", usd * inr }' "${evs[@]}" || { gcp_log "cost: estimate failed"; echo 0; }
}
# driver_start_cached: driver_start_s, kept in $RP_STATE/driver-start-s once
# known (the cost watch asks every few minutes); RP_DRIVER_START_S wins
driver_start_cached() {
	local c="$RP_STATE/driver-start-s" s
	if [[ -n ${RP_DRIVER_START_S:-} ]]; then echo "$RP_DRIVER_START_S"; return; fi
	if [[ -s $c ]]; then cat "$c"; return; fi
	s="$(driver_start_s)" || { gcp_log "cost: the driver's start time is unknown; its hours are left out"; return 0; }
	mkdir -p "$RP_STATE" && printf '%s\n' "$s" >"$c"
	echo "$s"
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
		local t0 wait_s
		t0="$(date -u +%FT%TZ)"
		# in the background, so the cost watch's TERM is handled at once; the
		# step runs as it did inside $(...): set -e ignored, a failing line
		# inside is the step's own business
		{ "$@" || exit $?; } >"$RP_STATE/step.out" 2>&1 &
		STEP_CHILD=$!
		wait "$STEP_CHILD" || rc=$?
		STEP_CHILD=""
		out="$(cat "$RP_STATE/step.out")"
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
		if ((try < 3)); then
			# a stockout or an API hiccup passes with time, not with a quick retry
			wait_s="${RP_RETRY_BASE_S:-30}"
			[[ $kind == create || $kind == ready ]] && wait_s="${RP_RETRY_CREATE_S:-120}"
			wait_s=$((wait_s * try))
			gcp_log "step $key failed (try $try); next try in $wait_s s"
			sleep "$wait_s"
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
	# the smoke has its own tree: none of its rows, calibration, done steps or
	# start time reach the run's
	use_tree "$mode"
	mkdir -p "$RP_STATE" "$LAB"
	[[ -f $RP_STATE/started ]] || date +%s >"$RP_STATE/started"
	rm -f "$RP_STATE/finished" "$RP_STATE/cost-over"
	if [[ $BACKEND == gcp ]]; then
		export GCP_DRIVER_IP="${GCP_DRIVER_IP:-$(hostname -I | awk '{ print $1 }')}"
		export GCP_LABPC_SHA256="${GCP_LABPC_SHA256:-$(sha256sum "$LAB_RUN/serve/lab-pc.sh" | cut -d' ' -f1)}"
		trap on_term TERM
		cost_watch &
		CW_PID=$!
		trap 'kill "$CW_PID" 2>/dev/null || true' EXIT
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
	use_tree "${1:-$(active_tree)}"
	phase="$(cat "$RP_STATE/phase" 2>/dev/null || echo "not started")"
	echo "MODE $TREE (results in $LAB)"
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
	total="$(awk -F'\t' '$1 == "_runs" { print $3 }' "$RP_STATE/plan-blocks.tsv" 2>/dev/null || true)"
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
	[[ $BACKEND == gcp ]] && status_lifetimes "$now"
	[[ $BACKEND == gcp ]] && status_vms
	if [[ ! -f $RP_STATE/finished && -n ${tot:-} ]] && _fgt "$el" "$(_fl "$tot * $GCP_OVERRUN_FACTOR")"; then
		echo "WARNING OVERRUN elapsed $el h is over $GCP_OVERRUN_FACTOR x the plan ($tot h): fetch and report (Step 6)"
	fi
	return 0
}

# status_vms: the measured VMs still up (none after the smoke's or a set's end)
status_vms() {
	local vms
	if vms="$("$GCP_DIR/vms.sh" status 2>>"${GCP_LOG:-/dev/null}")"; then
		if [[ -z $vms ]]; then echo "MEASURED-VMS none"
		else echo "MEASURED-VMS $(awk '{ printf "%s%s (%s %s)", s, $1, $2, $3; s = ", " }' <<<"$vms")"; fi
	else
		echo "MEASURED-VMS unknown (listing the VMs failed)"
	fi
}

# driver_start_s: when GCP started the driver (its --max-run-duration counts
# from there): RP_DRIVER_START_S, else GCP's lastStartTimestamp, else boot time
driver_start_s() {
	local ts
	if [[ -n ${RP_DRIVER_START_S:-} ]]; then echo "$RP_DRIVER_START_S"; return; fi
	ts="$(gcloud compute instances describe "$GCP_DRIVER" --zone="$GCP_DRIVER_ZONE" --format='value(lastStartTimestamp)' 2>/dev/null || true)"
	if [[ -n $ts ]] && date -d "$ts" +%s 2>/dev/null; then return; fi
	gcp_log "status: no lastStartTimestamp from gcloud; the driver's time left counts from its boot"
	date -d "$(uptime -s)" +%s
}
# status_lifetimes <now>: the driver's and pc00's time left before GCP deletes
# them (--max-run-duration), each with a WARNING line when close
status_lifetimes() {
	local now="$1" ds max left c h
	max="${GCP_DRIVER_MAX_RUN%h}"
	ds="$(driver_start_s)"
	if [[ -n $ds ]]; then
		left="$(awk -v m="$max" -v s="$ds" -v n="$now" 'BEGIN { printf "%.0f", m - (n - s) / 3600 }')"
		echo "DRIVER left=$left h of $max h (then GCP deletes the driver with every result on it)"
		if ((left < GCP_DRIVER_WARN_H)); then
			echo "WARNING DRIVER-ENDS in $left h: fetch now (Step 7) and send the file; the run cannot finish on this driver"
		fi
	fi
	# pc00 (all sets) alive: its last create after its last delete
	c="$(awk -F'\t' '$3 == "pp-pc00" { if ($2 == "create") c = $1; else if ($2 == "delete") c = "" } END { print c }' "$LAB/gcp-vm-events.tsv" 2>/dev/null || true)"
	h="$(awk -F'\t' '$2 == "pp-pc00" { h = $4 } END { print h }' "$LAB/gcp-vm-backstops.tsv" 2>/dev/null || true)"
	if [[ -n $c && -n $h ]]; then
		left="$(awk -v h="$h" -v c="$c" -v n="$now" 'BEGIN { printf "%.0f", h - (n - c) / 3600 }')"
		echo "PC00 backstop left=$left h of $h h"
		if ((left < GCP_PC00_WARN_H)); then
			echo "WARNING PC00-BACKSTOP in $left h GCP deletes pc00 (the run's submitter): fetch now (Step 7) and report (Step 6)"
		fi
	fi
}

# pack_inner: one tarball of every result tree (results/lab and, if there,
# results/lab-smoke) plus a lab bundle of the active tree collected for this
# fetch into a fresh folder (collect.sh refuses a non-empty one); in the
# tarball it is lab-bundle/. The run goes on meanwhile (files that change while
# packed are taken as they are; the next fetch has them whole). Each tarball
# holds everything so far, so older tarballs and bundles are removed.
pack_inner() {
	local out stamp broot bundle prefix=pp-results d rc=0
	use_tree "$(active_tree)"
	[[ $TREE == smoke ]] && prefix=pp-smoke
	stamp="$(date +%Y%m%d-%H%M%S)"
	mkdir -p "$LAB/raw" "$RP_STATE"
	{ echo "cost_estimate_inr $(cost_inr)"; echo "price_vcpu_h_usd $GCP_PRICE_VCPU_H_USD inr_per_usd $GCP_INR_PER_USD"; echo "written_utc $(date -u +%FT%TZ)"; } >"$LAB/cost-estimate.txt"
	if [[ $BACKEND == gcp ]]; then
		journalctl --user -u "$UNIT" -u pp-serve -o short-iso-precise --no-pager 2>/dev/null | gzip >"$LAB/raw/driver-journal.txt.gz" ||
			gcp_log "pack: driver journal not readable"
	fi
	cp "$RP_STATE/timeline.tsv" "$LAB/raw/timeline-utc.tsv" 2>/dev/null || gcp_log "pack: no step timeline yet"
	cp "$RP_STATE/plan.txt" "$LAB/plan.txt" 2>/dev/null || gcp_log "pack: no plan yet"
	broot="$HOME/Documents/pipedpeer"
	mkdir -p "$broot"
	bundle="$(mktemp -d "$broot/lab-bundle-$stamp.XXXX")"
	local -a extra=() trees=()
	if (cd "$CAMP" && ./collect.sh --to "$bundle") >"$RP_STATE/collect.log" 2>&1; then
		extra=(--transform "s,^$(basename "$bundle"),lab-bundle," -C "$broot" "$(basename "$bundle")")
	else
		blocker "collect.sh failed (see gcp-run/collect.log); packing the results without the bundle (partial folder left at $bundle)"
	fi
	for d in "$LAB_RUN" "$LAB_SMOKE"; do [[ -d $d ]] && trees+=("$(basename "$d")"); done
	out="$(mktemp --suffix=.tar.gz "$HOME/$prefix-$stamp-XXXX")"
	tar czf "$out" --warning=no-file-changed -C "$(dirname "$LAB_RUN")" "${trees[@]}" "${extra[@]}" || rc=$?
	if ((rc > 1)); then blocker "pack: tar failed (exit $rc)"; rm -f "$out"; return 1; fi
	((rc == 0)) || gcp_log "pack: files changed while packed (the run goes on); the next fetch has them whole"
	find "$HOME" -maxdepth 1 \( -name 'pp-results-*.tar.gz' -o -name 'pp-smoke-*.tar.gz' \) ! -path "$out" -print -delete |
		while IFS= read -r d; do gcp_log "pack: removed the older tarball $d"; done
	find "$broot" -mindepth 1 -maxdepth 1 -name 'lab-bundle-*' ! -path "$bundle" -print -exec rm -rf {} + |
		while IFS= read -r d; do gcp_log "pack: removed the older bundle $d"; done
	echo "PACKED $out"
	echo "PACKED-SUM $(stat -c %s "$out") $(sha256sum "$out" | cut -d' ' -f1)"
}

# --- Cloud Shell side -----------------------------------------------------

notes() { mkdir -p "$JOBS"; printf '%s %s\n' "$(date -u +%FT%TZ)" "$*" >>"$JOBS/notes.txt"; }

# cloud_check: gcloud can act (a new Cloud Shell asks to Authorize first; a
# command started before that click hangs) and points at the settings' project
cloud_check() {
	local p
	if ! timeout "${RP_AUTH_TIMEOUT_S:-60}" gcloud auth print-access-token >/dev/null 2>&1; then
		die "AUTHORIZE: gcloud cannot act yet. If the browser shows 'Authorize Cloud Shell', click Authorize; else run: gcloud auth login. Then run this command again."
	fi
	p="$(gcloud config get project 2>/dev/null || true)"
	if [[ -n ${GCP_PROJECT:-} && $p != "$GCP_PROJECT" ]]; then
		die "WRONG-PROJECT: gcloud points at '$p', the settings say '$GCP_PROJECT'. Run: gcloud config set project $GCP_PROJECT"
	fi
}

settings_print() {
	local k
	echo "SETTINGS file $RP_ENV_FILE"
	for k in $RP_SETTINGS; do printf 'SETTING %s=%s\n' "$k" "${!k:-}"; done
}
cmd_set() {
	local kv="${1:-}" k v
	[[ $kv == *=* ]] || die "usage: run-paper.sh set NAME=VALUE"
	k="${kv%%=*}" v="${kv#*=}"
	[[ " $RP_SETTINGS " == *" $k "* ]] || die "unknown setting $k (known: $RP_SETTINGS)"
	touch "$RP_ENV_FILE"
	{ grep -v "^$k=" "$RP_ENV_FILE" || true; printf '%s=%q\n' "$k" "$v"; } >"$RP_ENV_FILE.tmp"
	mv "$RP_ENV_FILE.tmp" "$RP_ENV_FILE"
	echo "SET $k=$v (in $RP_ENV_FILE; every later run-paper.sh call reads it)"
}

# job_alive <name>: the job's process is still there: its pid is alive and its
# command line is still this job's (a new Cloud Shell VM starts pids low again,
# so a saved pid can belong to another process)
job_alive() {
	local pid cmd
	pid="$(cat "$JOBS/$1.pid" 2>/dev/null || true)"
	[[ -n $pid ]] && kill -0 "$pid" 2>/dev/null || return 1
	cmd="$(tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null || true)"
	[[ $cmd == *"run-paper.sh _job $1"* ]]
}

# job_start <name>: run-paper.sh _job <name> in the background, in its own
# session (survives the calling shell and its timeout), log appended to
# $JOBS/<name>.log; a job of that name still running is not started twice.
job_start() {
	local name="$1"
	mkdir -p "$JOBS"
	if [[ ! -f $JOBS/$name.exit ]] && job_alive "$name"; then
		echo "ALREADY-RUNNING $name (log $JOBS/$name.log)"
		echo "Next: bash scripts/campaign/gcp/run-paper.sh wait $name"
		return 0
	fi
	rm -f "$JOBS/$name.exit"
	setsid bash "$GCP_DIR/run-paper.sh" _job "$name" >>"$JOBS/$name.log" 2>&1 </dev/null &
	echo "$!" >"$JOBS/$name.pid"
	echo "${name^^}-STARTED log=$JOBS/$name.log"
	echo "Next: bash scripts/campaign/gcp/run-paper.sh wait $name   (repeat until it prints JOB $name DONE or JOB $name FAILED)"
}
# _job <name>: the job body (_up, _fetch, _down) as its own process, so its
# set -e holds; the exit code goes to $JOBS/<name>.exit
job_run() {
	local name="$1" rc=0
	echo "$$" >"$JOBS/$name.pid"
	echo "=== $name started $(date -u +%FT%TZ) pid $$"
	bash "$GCP_DIR/run-paper.sh" "_$name" || rc=$?
	echo "=== $name exit=$rc $(date -u +%FT%TZ)"
	notes "job $name exit=$rc"
	echo "$rc" >"$JOBS/$name.exit"
	return "$rc"
}
# wait <name> [max_s]: up to max_s seconds (default 80, under an agent's
# 2-minute command limit); then the log's last lines and the job's state
cmd_wait() {
	local name="$1" max="${2:-80}" t0 rc
	[[ -f $JOBS/$name.log ]] || { echo "JOB $name NOT-STARTED (run: bash scripts/campaign/gcp/run-paper.sh $name)"; return 1; }
	t0="$(date +%s)"
	while [[ ! -f $JOBS/$name.exit ]]; do
		if ! job_alive "$name"; then
			sleep 1
			[[ -f $JOBS/$name.exit ]] && break
			tail -n 8 "$JOBS/$name.log"
			echo "JOB $name DIED without an exit code (Cloud Shell restarted?): run it again: bash scripts/campaign/gcp/run-paper.sh $name"
			return 1
		fi
		(($(date +%s) - t0 < max)) || break
		sleep "${RP_WAIT_POLL_S:-2}"
	done
	tail -n 8 "$JOBS/$name.log"
	if [[ -f $JOBS/$name.exit ]]; then
		rc="$(cat "$JOBS/$name.exit")"
		if [[ $rc == 0 ]]; then echo "JOB $name DONE"; return 0; fi
		echo "JOB $name FAILED exit=$rc (whole log: $JOBS/$name.log)"
		return 1
	fi
	echo "JOB $name RUNNING (call again: bash scripts/campaign/gcp/run-paper.sh wait $name)"
	return 4
}
jobs_brief() {
	local j
	for j in up fetch down; do
		[[ -f $JOBS/$j.log ]] || continue
		if [[ -f $JOBS/$j.exit ]]; then echo "JOB $j ended exit=$(cat "$JOBS/$j.exit")"; else echo "JOB $j running or died (bash scripts/campaign/gcp/run-paper.sh wait $j)"; fi
	done
	return 0
}

# bootstrap_script: what the driver runs (as unit pp-setup) to get the repo at
# the pin and set itself up. Survives an earlier cut-off try: dpkg is repaired
# first, a clone without a commit is replaced, the clone goes to a side folder
# and is moved in whole. ~/pp-setup.ok (the pin) marks it done.
bootstrap_script() {
	cat <<EOF
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
sudo dpkg --configure -a
sudo apt-get update -qq
sudo apt-get install -y -qq git >/dev/null
repo="\$HOME/Pipedpeer"
if [ -d "\$repo" ] && ! { [ -d "\$repo/.git" ] && git -C "\$repo" rev-parse --verify -q HEAD >/dev/null 2>&1; }; then
	echo "bootstrap: \$repo is not a whole clone (an earlier try was cut off): cloning again"
	rm -rf "\$repo"
fi
if [ ! -d "\$repo" ]; then
	rm -rf "\$repo.part"
	if [ -f "\$HOME/pipedpeer.bundle" ]; then git clone -q "\$HOME/pipedpeer.bundle" "\$repo.part"
	else git clone -q --branch $(q "$GCP_REPO_BRANCH") $(q "$GCP_REPO_URL") "\$repo.part"; fi
	mv "\$repo.part" "\$repo"
else
	echo "bootstrap: reusing \$repo"
fi
cd "\$repo"
if [ -f "\$HOME/pipedpeer.bundle" ]; then git fetch -q "\$HOME/pipedpeer.bundle"; else git fetch -q origin $(q "$GCP_REPO_BRANCH"); fi
git checkout -q --detach $(q "$GCP_PIN_COMMIT")
bash scripts/campaign/gcp/driver-setup.sh
echo $(q "$GCP_PIN_COMMIT") >"\$HOME/pp-setup.ok"
EOF
}
# setup_start_cmd / setup_status_cmd: on the driver over one short ssh each
setup_start_cmd() {
	cat <<EOF
if [ "\$(cat ~/pp-setup.ok 2>/dev/null)" = $(q "$GCP_PIN_COMMIT") ]; then echo SETUP-ALREADY-DONE; exit 0; fi
if systemctl --user is-active -q pp-setup; then echo SETUP-ALREADY-RUNNING; exit 0; fi
sudo loginctl enable-linger "\$USER"
systemctl --user reset-failed pp-setup 2>/dev/null || true
rm -f ~/pp-setup.ok ~/pp-setup.exit
printf '%s\n' $(q "$(bootstrap_script)") >~/pp-bootstrap.sh
echo "=== setup started \$(date -u +%FT%TZ)" >>~/pp-setup.log
systemd-run --user --unit=pp-setup --collect bash -c 'bash ~/pp-bootstrap.sh >>~/pp-setup.log 2>&1; echo \$? >~/pp-setup.exit' && echo SETUP-STARTED
EOF
}
setup_status_cmd() {
	cat <<EOF
if [ -f ~/pp-setup.exit ]; then
	if [ "\$(cat ~/pp-setup.exit)" = 0 ] && [ "\$(cat ~/pp-setup.ok 2>/dev/null)" = $(q "$GCP_PIN_COMMIT") ]; then echo "SETUP-DONE \$(grep DRIVER-READY ~/pp-setup.log | tail -1)"
	else echo "SETUP-FAILED exit=\$(cat ~/pp-setup.exit) last: \$(tail -1 ~/pp-setup.log)"; fi
elif systemctl --user is-active -q pp-setup; then echo "SETUP-RUNNING last: \$(tail -1 ~/pp-setup.log 2>/dev/null)"
elif [ "\$(cat ~/pp-setup.ok 2>/dev/null)" = $(q "$GCP_PIN_COMMIT") ]; then echo SETUP-DONE
else echo "SETUP-FAILED the setup ended without an exit code; last: \$(tail -1 ~/pp-setup.log 2>/dev/null)"; fi
EOF
}

# up_job: network, service account, driver, then the driver's own setup as a
# systemd unit there (pp-setup), polled until it ends. Every part is skipped
# when already there, so running up again resumes.
up_job() {
	[[ -n $GCP_PIN_COMMIT ]] || die "GCP_PIN_COMMIT is empty in config.sh: the commit to measure is not set"
	local proj sa st line t0
	settings_print
	proj="${GCP_PROJECT:-$(gcloud config get project)}"
	sa="$GCP_DRIVER_SA@$proj.iam.gserviceaccount.com"
	gc services enable compute.googleapis.com iam.googleapis.com iap.googleapis.com
	"$GCP_DIR/net.sh" up
	if ! gcloud iam service-accounts list --format="value(email)" | grep -qxF "$sa"; then
		gc iam service-accounts create "$GCP_DRIVER_SA" --display-name="pipedpeer lab driver"
	fi
	gc projects add-iam-policy-binding "$proj" --member="serviceAccount:$sa" --role="$GCP_DRIVER_ROLE" --condition=None >/dev/null
	if ! gcp_instances | awk -F'\t' -v n="$GCP_DRIVER" '$1 == n { f = 1 } END { exit !f }'; then
		gc compute instances create "$GCP_DRIVER" --zone="$GCP_DRIVER_ZONE" --machine-type="$GCP_DRIVER_TYPE" \
			--subnet="$GCP_NET-${GCP_DRIVER_ZONE%-*}" --no-address \
			--image-family="$GCP_IMAGE_FAMILY" --image-project="$GCP_IMAGE_PROJECT" \
			--boot-disk-size="${GCP_DISK_GB}GB" --boot-disk-type="$GCP_DISK_TYPE" \
			--max-run-duration="$GCP_DRIVER_MAX_RUN" --instance-termination-action=DELETE \
			--service-account="$sa" --scopes=cloud-platform --labels=pp-lab=driver
		notes "DRIVER-CREATED $GCP_DRIVER (GCP deletes it $GCP_DRIVER_MAX_RUN later; status shows the time left)"
	fi
	local tries=0
	until drv "true" >/dev/null 2>&1; do
		tries=$((tries + 1))
		((tries < 20)) || die "cannot ssh to $GCP_DRIVER through IAP after 20 tries"
		sleep "${RP_SSH_RETRY_S:-15}"
	done
	if [[ -n ${GCP_BUNDLE:-} ]]; then
		gc compute scp --zone="$GCP_DRIVER_ZONE" --tunnel-through-iap --quiet "$GCP_BUNDLE" "$GCP_DRIVER:pipedpeer.bundle"
	fi
	st="$(drv "$(setup_start_cmd)")" || die "starting the driver's setup failed: $st"
	echo "$st"
	t0="$(date +%s)"
	while :; do
		line="$(drv "$(setup_status_cmd)" 2>&1 | tail -1)" || line="SETUP-UNKNOWN ssh failed"
		echo "$(date -u +%TZ) $line"
		case "$line" in
			SETUP-DONE*) break ;;
			SETUP-FAILED*)
				drv "tail -n 30 ~/pp-setup.log" || gcp_log "up: could not read the driver's setup log"
				die "UP-FAILED the driver's setup failed (its log is above; run up again once to retry)" ;;
		esac
		(($(date +%s) - t0 < ${RP_SETUP_TIMEOUT_S:-3600})) || die "UP-FAILED the driver's setup is not done after ${RP_SETUP_TIMEOUT_S:-3600} s"
		sleep "${RP_POLL_S:-30}"
	done
	notes "UP-OK driver=$GCP_DRIVER commit=$GCP_PIN_COMMIT"
	echo "UP-OK driver=$GCP_DRIVER commit=$GCP_PIN_COMMIT"
}

cmd_start() {
	local mode="$1"
	echo "Plan before the start (config.sh estimates; status shows the driver's own after calibrate):"
	gcp_plan "$mode"
	if [[ $BACKEND == local ]]; then inner "$mode"; return; fi
	settings_print
	local envs
	envs="--setenv=GCP_LAYOUTS=$(q "$GCP_LAYOUTS") --setenv=GCP_SETS=$(q "$GCP_SETS") --setenv=GCP_SCALE_NS=$(q "$GCP_SCALE_NS") --setenv=GCP_E23_BUDGET_H=$(q "$GCP_E23_BUDGET_H") --setenv=GCP_PIN_COMMIT=$(q "$GCP_PIN_COMMIT") --setenv=GCP_COST_STOP_INR=$(q "$GCP_COST_STOP_INR") --setenv=GCP_ZONE_CENTRAL=$GCP_ZONE_CENTRAL --setenv=GCP_ZONE_EAST=$GCP_ZONE_EAST --setenv=GCP_ZONE_WEST=$GCP_ZONE_WEST --setenv=GCP_DRIVER_ZONE=$GCP_DRIVER_ZONE --setenv=RP_ON_DRIVER=1 --setenv=LAB_INHIBITED=1"
	local rc=0
	drv "RP_ON_DRIVER=1 bash \$HOME/Pipedpeer/scripts/campaign/gcp/run-paper.sh _start $mode $envs" || rc=$?
	notes "START $mode asked, exit $rc"
	if ((rc != 0)); then echo "NOT-STARTED $mode (exit $rc): see the lines above"; return "$rc"; fi
	echo "Check progress with: bash scripts/campaign/gcp/run-paper.sh status"
}

# start_unit <mode> [--setenv=...]: on the driver, the unit for <mode> unless
# it may not start now. Refused (exit 3): the unit is busy with the other
# tree (the smoke still running when the run is asked), or this tree has not
# started yet and a measured VM is up that it did not create (a smoke that
# died before its end leaves its VMs, with the smoke's zones and backstop).
# A tree that has started resumes; vms.sh replaces a VM whose labels differ.
start_unit() {
	local mode="$1" busy left
	shift
	if systemctl --user is-active -q "$UNIT"; then
		busy="$(active_tree)"
		if [[ $busy == "$mode" ]]; then echo "ALREADY-RUNNING $mode"; return 0; fi
		if [[ $busy == smoke ]]; then
			echo "SMOKE-STILL-RUNNING the smoke is still running on the driver (unit $UNIT); the run does not start beside it."
			echo "Wait for the smoke (status), or, when our reply says to start the run anyway, first run: bash scripts/campaign/gcp/run-paper.sh clear-smoke"
		else
			echo "RUN-RUNNING the run is running on the driver (unit $UNIT); a smoke never starts beside it."
		fi
		return 3
	fi
	use_tree "$mode"
	if [[ ! -f $RP_STATE/started ]]; then
		left="$(leftover_vms)" || { echo "CANNOT-LIST-VMS listing the measured VMs failed; nothing started (try again)"; return 1; }
		if [[ -n $left ]]; then
			echo "LEFTOVER-VMS the $mode does not start: these measured VMs are up and it did not create them:"
			printf '  %s\n' "$left"
			echo "Delete them with: bash scripts/campaign/gcp/run-paper.sh clear-smoke   then start the $mode again"
			return 3
		fi
	fi
	systemctl --user reset-failed "$UNIT" 2>/dev/null || true
	systemd-run --user --unit="$UNIT" --collect "$@" bash "$GCP_DIR/run-paper.sh" _inner "$mode" || { echo "START-FAILED systemd-run exited non-zero"; return 1; }
	echo "STARTED $mode"
}
# leftover_vms: our VMs that are up while this tree's events do not show them
# created (and not deleted since), one "name zone status" line each
leftover_vms() {
	local alive vms name zone st _ip
	alive="$(awk -F'\t' '$2 == "create" { a[$3] = 1 } $2 == "delete" { delete a[$3] } END { for (n in a) print n }' "$LAB/gcp-vm-events.tsv" 2>/dev/null || true)"
	vms="$("$GCP_DIR/vms.sh" status)" || return 1
	while read -r name zone st _ip; do
		[[ -n $name ]] || continue
		grep -qxF "$name" <<<"$alive" || echo "$name $zone $st"
	done <<<"$vms"
}
# clear_smoke: on the driver: stop the smoke if its unit runs and delete every
# measured VM (in the smoke's events); refused once the run has started
clear_smoke() {
	local left
	if [[ -f $STATE_RUN/started ]]; then
		echo "REFUSED clear-smoke: the run has started on this driver; the VMs are the run's (see status). Nothing changed."
		return 3
	fi
	if systemctl --user is-active -q "$UNIT"; then
		systemctl --user stop "$UNIT" || { echo "CLEAR-SMOKE-FAILED stopping the unit $UNIT failed; run clear-smoke again"; return 1; }
		mkdir -p "$STATE_SMOKE"
		echo "STOPPED by clear-smoke $(date -u +%FT%TZ)" >"$STATE_SMOKE/phase"
		echo "SMOKE-STOPPED unit $UNIT"
	fi
	use_tree smoke
	"$GCP_DIR/vms.sh" delete --measured || { echo "CLEAR-SMOKE-FAILED deleting the measured VMs failed; run clear-smoke again"; return 1; }
	left="$("$GCP_DIR/vms.sh" status)" || { echo "CLEAR-SMOKE-FAILED listing the VMs failed; run clear-smoke again"; return 1; }
	if [[ -n $left ]]; then echo "CLEAR-SMOKE-FAILED still up: $left; run clear-smoke again"; return 1; fi
	echo "CLEAR-SMOKE-OK no measured VM is left; the run can start"
}

# fetch_job: pack on the driver (the run goes on), copy, check size and
# sha256 against the driver's, then remove older copies here
fetch_job() {
	local out path sum bytes sha name dir lb lsha
	dir="${RP_FETCH_DIR:-$HOME/pp-results}"
	mkdir -p "$dir"
	out="$(drv "GCP_DRIVER_ZONE=$(q "$GCP_DRIVER_ZONE") RP_ON_DRIVER=1 bash \$HOME/Pipedpeer/scripts/campaign/gcp/run-paper.sh _pack" 2>&1)" ||
		die "FETCH-FAILED packing on the driver failed: $(tail -3 <<<"$out")"
	printf '%s\n' "$out" | grep -v '^PACKED' || true
	path="$(sed -n 's/^PACKED //p' <<<"$out" | tail -1)"
	sum="$(sed -n 's/^PACKED-SUM //p' <<<"$out" | tail -1)"
	[[ -n $path && -n $sum ]] || die "FETCH-FAILED the driver did not pack a tarball"
	read -r bytes sha <<<"$sum"
	name="$(basename "$path")"
	gc compute scp --zone="$GCP_DRIVER_ZONE" --tunnel-through-iap --quiet "$GCP_DRIVER:$path" "$dir/$name.part" ||
		{ rm -f "$dir/$name.part"; die "FETCH-INCOMPLETE the copy from the driver failed; run fetch again"; }
	lb="$(stat -c %s "$dir/$name.part")" lsha="$(sha256sum "$dir/$name.part" | cut -d' ' -f1)"
	if [[ $lb != "$bytes" || $lsha != "$sha" ]]; then
		rm -f "$dir/$name.part"
		die "FETCH-INCOMPLETE copy has $lb bytes sha256 $lsha, the driver's $bytes bytes sha256 $sha; run fetch again (older copies kept)"
	fi
	mv "$dir/$name.part" "$dir/$name"
	find "$dir" -maxdepth 1 \( -name 'pp-results-*.tar.gz' -o -name 'pp-smoke-*.tar.gz' \) ! -name "$name" -print -delete |
		while IFS= read -r f; do gcp_log "fetch: removed the older copy $f (the new one holds everything)"; done
	notes "FETCHED $dir/$name bytes=$lb"
	echo "FETCHED $dir/$name bytes=$lb sha256=$lsha VERIFIED"
	echo "cloudshell download $dir/$name"
}

cmd_fetch_local() {
	# the runs live in the driver container's volume: copy them out first
	mkdir -p "$LAB_RUN"
	"${RP_LOCAL_RT:-docker}" cp "${RP_LOCAL_DRV:-ubudrv}:$DLAB_RUN/." "$LAB_RUN/" || die "local fetch: copying $DLAB_RUN out of the driver container failed"
	if "${RP_LOCAL_RT:-docker}" exec "${RP_LOCAL_DRV:-ubudrv}" test -d "$DLAB_RUN-smoke" >/dev/null 2>&1; then
		mkdir -p "$LAB_SMOKE"
		"${RP_LOCAL_RT:-docker}" cp "${RP_LOCAL_DRV:-ubudrv}:$DLAB_RUN-smoke/." "$LAB_SMOKE/" || gcp_log "local fetch: copying the smoke tree failed"
	fi
	pack_inner
}

down_job() {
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
	notes "DOWN-OK"
	echo "DOWN-OK (now run: bash scripts/campaign/gcp/run-paper.sh nothing-left)"
}

on_cloud() { [[ $BACKEND == gcp && ${RP_ON_DRIVER:-0} != 1 ]]; }

case "${1:-}" in
	quota)
		if [[ $BACKEND == local ]]; then echo "QUOTA OK (local backend: no cloud quota)"; exit 0; fi
		cloud_check
		exec "$GCP_DIR/quota.sh" ;;
	up)
		# the lab of RP_LOCAL_N PCs the run's create step expects (marked done)
		if [[ $BACKEND == local ]]; then be_create local local; exit; fi
		cloud_check
		job_start up ;;
	wait) cmd_wait "${2:?wait up|fetch|down [seconds]}" "${3:-80}" ;;
	smoke | run)
		on_cloud && cloud_check
		cmd_start "$1" ;;
	clear-smoke)
		if [[ $BACKEND == local ]]; then echo "CLEAR-SMOKE-OK (local backend: no cloud VMs)"; exit 0; fi
		if [[ ${RP_ON_DRIVER:-0} == 1 ]]; then clear_smoke; exit; fi
		cloud_check
		drv "RP_ON_DRIVER=1 bash \$HOME/Pipedpeer/scripts/campaign/gcp/run-paper.sh _clear_smoke" ;;
	estimate) gcp_plan "${2:-run}" ;;
	status)
		if [[ $BACKEND == local || ${RP_ON_DRIVER:-0} == 1 ]]; then status_inner "${2:-}"
		else
			cloud_check
			mkdir -p "$JOBS"
			drv "GCP_DRIVER_ZONE=$(q "$GCP_DRIVER_ZONE") RP_ON_DRIVER=1 bash \$HOME/Pipedpeer/scripts/campaign/gcp/run-paper.sh _status $(q "${2:-}")"
			jobs_brief
		fi ;;
	fetch)
		if [[ $BACKEND == local ]]; then cmd_fetch_local; exit; fi
		cloud_check
		job_start fetch ;;
	down)
		if [[ $BACKEND == local ]]; then "$LOCAL_LAB" down; exit; fi
		cloud_check
		job_start down ;;
	nothing-left)
		if [[ $BACKEND == local ]]; then echo "NOTHING-LEFT (local backend: nothing in a cloud)"; exit 0; fi
		cloud_check
		exec "$GCP_DIR/nothing-left.sh" ;;
	set) cmd_set "${2:-}" ;;
	settings) settings_print ;;
	_inner) inner "${2:?_inner smoke|run}" ;;
	_start) shift; start_unit "$@" ;;
	_clear_smoke) clear_smoke ;;
	_status) status_inner "${2:-}" ;;
	_pack) pack_inner ;;
	_job) job_run "${2:?_job up|fetch|down}" ;;
	_up) up_job ;;
	_fetch) fetch_job ;;
	_down) down_job ;;
	-h | --help | help) usage ;;
	*) usage >&2; exit 1 ;;
esac
