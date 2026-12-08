#!/usr/bin/env bash
# raywatch.sh: the Ray watchdog of the GCP run (runs on the driver).
#
#   raywatch.sh check
#       "RAY ok <mem>" (exit 0) or "RAY stall <mem>" (exit 1): `ray status` on
#       the head (pc00) answering within RAYWATCH_TIMEOUT s (60), plus the head
#       unit's memory (MemoryCurrent/MemoryPeak of lab-ray) and free -m.
#   raywatch.sh guard <point> -- <command...>
#       runs one Ray point: check before it and every RAYWATCH_INTERVAL s (30)
#       while it runs. On a stall: RAY-STALL with the memory numbers goes to
#       $LAB/BLOCKERS.md, the point's command is stopped, Ray is restarted via
#       cluster.sh (`up <n> --systems ray` stops Ray first) and the point is
#       retried once. A second stall logs "RAY-STALL <point> skipped" and exits
#       3: the Ray arm is skipped for that point and the run goes on.
#       Otherwise the command's own exit code.
# RAYWATCH_CHECK_CMD / RAYWATCH_RESTART_CMD replace the check and the restart
# (tests). The last state goes to $LAB/raywatch.state for run-paper.sh status.
set -uo pipefail
GCP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CAMP="${RP_CAMPAIGN_DIR:-$(cd "$GCP_DIR/.." && pwd)}"
# shellcheck source=/dev/null
source "$CAMP/lib.sh"
LAB="${LAB_RESULTS:-$LAB}"
interval="${RAYWATCH_INTERVAL:-30}" tmo="${RAYWATCH_TIMEOUT:-60}"

mem() {
	if [[ -n ${RAYWATCH_CHECK_CMD:-} ]]; then echo "mem=n/a"; return; fi
	lab_ssh pc00 "systemctl --user show lab-ray -p MemoryCurrent -p MemoryPeak --value | paste -sd/; free -m | awk 'NR==2 { print \"used_mib=\" \$3 \" avail_mib=\" \$7 }'" 2>/dev/null | paste -sd' ' || echo "mem=unreadable"
}
check() {
	local m rc
	m="$(mem)"
	if [[ -n ${RAYWATCH_CHECK_CMD:-} ]]; then
		bash -c "$RAYWATCH_CHECK_CMD" >/dev/null 2>&1; rc=$?
	else
		lab_ssh pc00 "timeout $tmo ~/pipedpeer-lab/venv/bin/ray status" >/dev/null 2>&1; rc=$?
	fi
	if ((rc == 0)); then echo "RAY ok $m"; else echo "RAY stall $m"; fi
	printf '%s %s\n' "$(date -Is)" "$( ((rc == 0)) && echo ok || echo stall) $m" >"$LAB/raywatch.state"
	return $((rc != 0))
}
restart() {
	local n
	if [[ -n ${RAYWATCH_RESTART_CMD:-} ]]; then bash -c "$RAYWATCH_RESTART_CMD"; return; fi
	n="$(awk -F'\t' '!/^#/ && NF >= 3' "$LAB/hosts.tsv" | wc -l)"
	lab_ssh pc00 "systemctl --user stop 'lab-*-ray-*'" >/dev/null 2>&1 || lab_log "raywatch: no ray run unit to stop on pc00"
	"$CAMP/cluster.sh" up "$n" --systems ray || lab_log "raywatch: cluster.sh up $n --systems ray failed"
}
blocker() { printf '%s %s\n' "$(date -Is)" "$*" >>"$LAB/BLOCKERS.md"; lab_log "raywatch: $*"; }

guard() {
	local point="$1" attempt pid st stalled rc
	shift
	[[ ${1:-} == -- ]] && shift
	for attempt in 1 2; do
		stalled=""
		if ! st="$(check)"; then
			stalled="before the point: $st"
		else
			"$@" &
			pid=$!
			while kill -0 "$pid" 2>/dev/null; do
				sleep "$interval"
				kill -0 "$pid" 2>/dev/null || break
				if ! st="$(check)"; then
					stalled="during the point: $st"
					pkill -P "$pid" 2>/dev/null
					kill "$pid" 2>/dev/null
					break
				fi
			done
			if [[ -z $stalled ]]; then
				wait "$pid"; rc=$?
				return "$rc"
			fi
			wait "$pid" 2>/dev/null
		fi
		blocker "RAY-STALL $point attempt $attempt $stalled"
		if ((attempt == 1)); then restart; fi
	done
	blocker "RAY-STALL $point skipped (Ray arm not run for this point)"
	return 3
}

case "${1:-}" in
	check) check ;;
	guard) shift; [[ -n ${1:-} ]] || { echo "usage: raywatch.sh guard <point> -- <command...>" >&2; exit 1; }; guard "$@" ;;
	*) sed -n '2,19p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 1 ;;
esac
