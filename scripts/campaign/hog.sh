#!/usr/bin/env bash
# hog.sh: a CPU hog on this machine, for E23's busy-peer condition (FEAT-H).
#
#   hog.sh start   -> HOG pid=<pgid> cpus=<k> of=<usable> tool=<stress-ng|loop> pinned=<list|none>
#   hog.sh stop    -> HOG-STOPPED pid=<pgid> | HOG-NONE
#   hog.sh show    -> HOG-RUNNING pid=<pgid> | HOG-NONE
#
# start busies half of this machine's usable CPUs (at least one), each pinned
# to one CPU: usable = the CPUs this process may run on (cpuset) capped by the
# cgroup CPU quota (cpu.max), so a container capped at 2 CPUs on a 16-core host
# gets one hog thread, not eight. stress-ng is used when installed, else shell
# busy loops pinned with taskset. The hog runs in its own session, detached,
# and ends by itself after HOG_MAX_S (21600) so a lost driver never leaves it
# running; stop kills its whole process group. A second start replaces the
# first. State: $HOG_DIR (~/pipedpeer-lab/hog): hog.pid, hog.log.
set -euo pipefail

dir="${HOG_DIR:-$HOME/pipedpeer-lab/hog}"
max_s="${HOG_MAX_S:-21600}"
pidf="$dir/hog.pid"

# allowed_cpus: this process's CPU ids, one per line (Cpus_allowed_list).
allowed_cpus() {
	local list part a b
	list="$(awk '/^Cpus_allowed_list:/ { print $2 }' /proc/self/status 2>/dev/null || true)"
	if [[ -z $list ]]; then
		echo "hog.sh: no Cpus_allowed_list in /proc/self/status; using nproc" >&2
		seq 0 $(($(nproc) - 1))
		return
	fi
	IFS=',' read -r -a parts <<<"$list"
	for part in "${parts[@]}"; do
		if [[ $part == *-* ]]; then
			a="${part%-*}" b="${part#*-}"
			seq "$a" "$b"
		else
			echo "$part"
		fi
	done
}

# quota_cpus: the cgroup v2 CPU quota in whole CPUs (rounded up), or nothing.
quota_cpus() {
	local cg q p
	cg="$(awk -F: '$1 == "0" { print $3 }' /proc/self/cgroup 2>/dev/null || true)"
	for f in "/sys/fs/cgroup${cg}/cpu.max" /sys/fs/cgroup/cpu.max; do
		[[ -r $f ]] || continue
		read -r q p <"$f" || continue
		if [[ $q =~ ^[0-9]+$ && $p =~ ^[0-9]+$ ]] && ((p > 0)); then
			echo $(((q + p - 1) / p))
		fi
		return 0
	done
}

running_pid() {
	local pid
	pid="$(cat "$pidf" 2>/dev/null || true)"
	[[ $pid =~ ^[0-9]+$ ]] && kill -0 -- "-$pid" 2>/dev/null && echo "$pid"
	return 0
}

stop() {
	local pid
	pid="$(running_pid)"
	if [[ -z $pid ]]; then
		rm -f "$pidf"
		echo "HOG-NONE"
		return 0
	fi
	kill -TERM -- "-$pid" 2>/dev/null || true
	for _ in $(seq 20); do kill -0 -- "-$pid" 2>/dev/null || break; sleep 0.1; done
	if kill -0 -- "-$pid" 2>/dev/null; then
		echo "hog.sh: group $pid ignored TERM; sending KILL" >&2
		kill -KILL -- "-$pid" 2>/dev/null || true
	fi
	rm -f "$pidf"
	printf '%s STOP pid=%s\n' "$(date -u +%FT%TZ)" "$pid" >>"$dir/hog.log"
	echo "HOG-STOPPED pid=$pid"
}

start() {
	local -a cpus=()
	local usable q k pinned tool pid
	stop >/dev/null
	mkdir -p "$dir"
	mapfile -t cpus < <(allowed_cpus)
	usable="${#cpus[@]}"
	q="$(quota_cpus)"
	if [[ -n $q ]] && ((q < usable)); then usable="$q"; fi
	k=$((usable / 2))
	((k >= 1)) || k=1
	pinned="$(printf '%s\n' "${cpus[@]:0:k}" | paste -sd,)"
	if command -v stress-ng >/dev/null 2>&1; then
		tool=stress-ng
		setsid stress-ng --cpu "$k" --cpu-load 100 --taskset "$pinned" --timeout "${max_s}s" </dev/null >>"$dir/hog.log" 2>&1 &
		pid=$!
	else
		tool=loop
		if ! command -v taskset >/dev/null 2>&1; then
			echo "hog.sh: taskset not found; the loops are not pinned" >&2
			pinned=none
		fi
		# shellcheck disable=SC2016  # expands in the hog's own shell
		setsid timeout "${max_s}" bash -c 'for c in $1; do if [ "$2" = none ]; then (while :; do :; done) & else taskset -c "$c" bash -c "while :; do :; done" & fi; done; wait' \
			hog "${pinned//,/ }" "$pinned" </dev/null >>"$dir/hog.log" 2>&1 &
		pid=$!
	fi
	echo "$pid" >"$pidf"
	sleep 0.2
	if ! kill -0 -- "-$pid" 2>/dev/null && ! kill -0 "$pid" 2>/dev/null; then
		echo "hog.sh: the hog ($tool) exited at once; see $dir/hog.log" >&2
		rm -f "$pidf"
		exit 1
	fi
	printf '%s START pid=%s cpus=%s of=%s tool=%s pinned=%s\n' "$(date -u +%FT%TZ)" "$pid" "$k" "$usable" "$tool" "$pinned" >>"$dir/hog.log"
	echo "HOG pid=$pid cpus=$k of=$usable tool=$tool pinned=$pinned"
}

case "${1:-}" in
	start) start ;;
	stop) stop ;;
	show) p="$(running_pid)"; if [[ -n $p ]]; then echo "HOG-RUNNING pid=$p"; else echo "HOG-NONE"; fi ;;
	*) sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//' >&2; exit 2 ;;
esac
