#!/usr/bin/env bash
# shape.sh: home-like links on one machine's egress (tc), for the GCP VMs and
# the local rehearsal containers alike.
#
#   shape.sh apply <lan|fibre|cable|unsteady> [--iface IF] [--delay-ms N]
#   shape.sh clear [--iface IF]
#   shape.sh show  [--iface IF]
#     -> SHAPE <profile> rate=<mbit|none> delay_ms=<n> iface=<if>
#
# lan = no rate limit; fibre = 100 Mbit/s; cable = 20 Mbit/s, each a tbf root
# qdisc; --delay-ms adds a netem child (or a netem root for lan). apply
# replaces whatever root qdisc is there, so applying twice leaves one. The
# profile shown is read back from tc (rate -> name), not remembered.
# unsteady (emulated, unsteady link) = tbf + netem whose rate and delay a
# detached cycler changes every SHAPE_PERIOD_S (4) s through the steps of
# SHAPE_CYCLE ("rate_mbit:delay_ms" pairs, 10-100 Mbit/s, 20-120 ms, plus
# --delay-ms); each change is logged with its UTC time to
# $SHAPE_STATE_DIR/cycle.log (/run/pipedpeer-shape) so a run can be matched
# to the link it saw. show names it unsteady while the cycler lives; clear and
# any apply stop it first.
# Exit 2 when tc is missing. Needs root: runs tc through sudo unless root
# (SHAPE_SUDO overrides the prefix; tests set it empty).
set -euo pipefail

usage() { sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'; }
die() { echo "shape.sh: $*" >&2; exit 1; }

cmd="${1:-}"; shift || true
iface="" delay=0 profile=""
if [[ $cmd == apply ]]; then profile="${1:-}"; shift || true; fi
while (($#)); do
	case "$1" in
		--iface) iface="${2:?--iface needs a value}"; shift 2 ;;
		--delay-ms) delay="${2:?--delay-ms needs a value}"; shift 2 ;;
		-h | --help) usage; exit 0 ;;
		*) usage >&2; die "unknown argument $1" ;;
	esac
done
state_dir="${SHAPE_STATE_DIR:-/run/pipedpeer-shape}"
period="${SHAPE_PERIOD_S:-4}"
cycle_steps="${SHAPE_CYCLE:-100:20 10:120 50:70 10:20 100:120 30:50 10:70 70:20}"
[[ $delay =~ ^[0-9]+$ ]] || die "--delay-ms must be a whole number, got '$delay'"
command -v tc >/dev/null 2>&1 || { echo "shape.sh: tc not found (install iproute2)" >&2; exit 2; }
if [[ -z $iface ]]; then
	iface="$(ip -4 route show default 2>/dev/null | awk '{ for (i = 1; i < NF; i++) if ($i == "dev") { print $(i + 1); exit } }')"
	[[ -n $iface ]] || die "no default route; pass --iface"
fi
if [[ -v SHAPE_SUDO ]]; then sudo_="$SHAPE_SUDO"; elif ((EUID == 0)); then sudo_=""; else sudo_="sudo"; fi

rate_of() { case "$1" in lan) echo none ;; fibre) echo 100 ;; cable) echo 20 ;; unsteady) echo cycle ;; *) return 1 ;; esac; }

burst_of() { local b=$(($1 * 1000000 / 8 / 100)); ((b < 65536)) && b=65536; echo "$b"; }

# cycler_pid: the live cycler's pid, or nothing.
cycler_pid() {
	local pid
	pid="$(cat "$state_dir/cycler.pid" 2>/dev/null || true)"
	[[ $pid =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null && echo "$pid"
	return 0
}

stop_cycler() {
	local pid
	pid="$(cycler_pid)"
	if [[ -n $pid ]]; then
		kill "$pid" 2>/dev/null || echo "shape.sh: could not stop the unsteady cycler (pid $pid)" >&2
		for _ in 1 2 3 4 5 6 7 8 9 10; do kill -0 "$pid" 2>/dev/null || break; sleep 0.1; done
		printf '%s STOP pid=%s\n' "$(date -u +%FT%T.%3NZ)" "$pid" >>"$state_dir/cycle.log"
	fi
	rm -f "$state_dir/cycler.pid"
}

# cycle: the unsteady loop (run detached by apply unsteady). Exits when its
# pid file names another process or a tc change fails (logged).
cycle() {
	local -a steps
	read -r -a steps <<<"$cycle_steps"
	local i=0 s r dl
	echo "$$" >"$state_dir/cycler.pid"
	while [[ "$(cat "$state_dir/cycler.pid" 2>/dev/null)" == "$$" ]]; do
		s="${steps[i % ${#steps[@]}]}" r="${s%%:*}" dl=$((${s##*:} + delay))
		if ! $sudo_ tc qdisc change dev "$iface" root handle 1: tbf rate "${r}mbit" burst "$(burst_of "$r")" latency 100ms ||
			! $sudo_ tc qdisc change dev "$iface" parent 1:1 handle 10: netem delay "${dl}ms" limit 100000; then
			printf '%s CYCLE-FAIL rate_mbit=%s delay_ms=%s iface=%s: tc change failed; cycler exits\n' "$(date -u +%FT%T.%3NZ)" "$r" "$dl" "$iface" >>"$state_dir/cycle.log"
			rm -f "$state_dir/cycler.pid"
			exit 1
		fi
		printf '%s STEP rate_mbit=%s delay_ms=%s iface=%s\n' "$(date -u +%FT%T.%3NZ)" "$r" "$dl" "$iface" >>"$state_dir/cycle.log"
		i=$((i + 1))
		sleep "$period"
	done
}

# has_root: a tbf or netem root qdisc is installed (the kernel default is not ours).
has_root() { tc qdisc show dev "$iface" 2>/dev/null | grep -Eq '^qdisc (tbf|netem) [0-9a-f]*: root'; }

clear_() {
	stop_cycler
	if has_root; then
		$sudo_ tc qdisc del dev "$iface" root || die "tc qdisc del on $iface failed"
	fi
}

show() {
	local out rate delay_ms name
	out="$(tc qdisc show dev "$iface" 2>/dev/null || true)"
	rate="$(awk '/^qdisc tbf/ { for (i = 1; i < NF; i++) if ($i == "rate") { print $(i + 1); exit } }' <<<"$out")"
	delay_ms="$(awk '/^qdisc netem/ { for (i = 1; i < NF; i++) if ($i == "delay") { v = $(i + 1); sub(/ms$/, "", v); sub(/\..*/, "", v); print v; exit } }' <<<"$out")"
	delay_ms="${delay_ms:-0}"
	if [[ -z $rate ]]; then
		rate=none
	else
		case "$rate" in
			*Gbit) rate=$((${rate%Gbit} * 1000)) ;;
			*Mbit) rate="${rate%Mbit}" ;;
			*Kbit) rate=$((${rate%Kbit} / 1000)) ;;
			*) die "cannot read tc rate '$rate' on $iface" ;;
		esac
	fi
	case "$rate" in none) name=lan ;; 100) name=fibre ;; 20) name=cable ;; *) name=unknown ;; esac
	[[ -n "$(cycler_pid)" ]] && name=unsteady
	[[ $rate == none ]] && rate=none || rate="${rate}mbit"
	printf 'SHAPE %s rate=%s delay_ms=%s iface=%s\n' "$name" "$rate" "$delay_ms" "$iface"
}

apply() {
	local rate burst
	rate="$(rate_of "$profile")" || die "unknown profile '$profile' (lan, fibre, cable)"
	# start from no qdisc: replacing a tbf root keeps its netem child, so the
	# next "add netem" fails (Exclusivity flag on) or an old delay stays
	clear_
	if [[ $rate == cycle ]]; then
		local first="${cycle_steps%% *}"
		[[ $first =~ ^[0-9]+:[0-9]+$ ]] || die "SHAPE_CYCLE step '$first' is not rate_mbit:delay_ms"
		$sudo_ tc qdisc replace dev "$iface" root handle 1: tbf rate "${first%%:*}mbit" burst "$(burst_of "${first%%:*}")" latency 100ms ||
			die "tc tbf on $iface failed"
		$sudo_ tc qdisc add dev "$iface" parent 1:1 handle 10: netem delay "$((${first##*:} + delay))ms" limit 100000 ||
			die "tc netem under tbf on $iface failed"
		mkdir -p "$state_dir" || die "cannot create $state_dir"
		setsid bash "$0" _cycle --iface "$iface" --delay-ms "$delay" </dev/null >>"$state_dir/cycle.log" 2>&1 &
		# the cycler writes its own pid; wait for it so show sees it at once
		for _ in $(seq 50); do [[ -n "$(cycler_pid)" ]] && break; sleep 0.1; done
		[[ -n "$(cycler_pid)" ]] || die "the unsteady cycler did not start (see $state_dir/cycle.log)"
		printf '%s START pid=%s period_s=%s steps=%s base_delay_ms=%s iface=%s\n' "$(date -u +%FT%T.%3NZ)" "$(cycler_pid)" "$period" "${cycle_steps// /,}" "$delay" "$iface" >>"$state_dir/cycle.log"
	elif [[ $rate == none ]]; then
		clear_
		if ((delay > 0)); then
			$sudo_ tc qdisc replace dev "$iface" root netem delay "${delay}ms" limit 100000 || die "tc netem on $iface failed"
		fi
	else
		# burst: 1% of a second at the rate, at least 64 KB so GSO packets pass.
		burst="$(burst_of "$rate")"
		$sudo_ tc qdisc replace dev "$iface" root handle 1: tbf rate "${rate}mbit" burst "$burst" latency 100ms ||
			die "tc tbf on $iface failed"
		if ((delay > 0)); then
			$sudo_ tc qdisc add dev "$iface" parent 1:1 handle 10: netem delay "${delay}ms" limit 100000 ||
				die "tc netem under tbf on $iface failed"
		fi
	fi
	show
}

case "$cmd" in
	apply) [[ -n $profile ]] || { usage >&2; exit 1; }; apply ;;
	clear) clear_; show ;;
	show) show ;;
	_cycle) cycle ;;
	-h | --help | help) usage ;;
	*) usage >&2; exit 1 ;;
esac
