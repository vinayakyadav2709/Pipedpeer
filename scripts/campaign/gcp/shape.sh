#!/usr/bin/env bash
# shape.sh: home-like links on one machine's egress (tc), for the GCP VMs and
# the local rehearsal containers alike.
#
#   shape.sh apply <lan|fibre|cable> [--iface IF] [--delay-ms N]
#   shape.sh clear [--iface IF]
#   shape.sh show  [--iface IF]
#     -> SHAPE <profile> rate=<mbit|none> delay_ms=<n> iface=<if>
#
# lan = no rate limit; fibre = 100 Mbit/s; cable = 20 Mbit/s, each a tbf root
# qdisc; --delay-ms adds a netem child (or a netem root for lan). apply
# replaces whatever root qdisc is there, so applying twice leaves one. The
# profile shown is read back from tc (rate -> name), not remembered.
# Exit 2 when tc is missing. Needs root: runs tc through sudo unless root
# (SHAPE_SUDO overrides the prefix; tests set it empty).
set -euo pipefail

usage() { sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; }
die() { echo "shape.sh: $*" >&2; exit 1; }

cmd="${1:-}"; shift || true
iface="" delay=0 profile=""
if [[ $cmd == apply ]]; then profile="${1:-}"; shift || true; fi
while (($#)); do
	case "$1" in
		--iface) iface="${2:?--iface needs a value}"; shift 2 ;;
		--delay-ms) delay="${2:?--delay-ms needs a value}"; shift 2 ;;
		-h | --help) usage; exit 0 ;;
		*) usage >&2; exit 1 ;;
	esac
done
[[ $delay =~ ^[0-9]+$ ]] || die "--delay-ms must be a whole number, got '$delay'"
command -v tc >/dev/null 2>&1 || { echo "shape.sh: tc not found (install iproute2)" >&2; exit 2; }
if [[ -z $iface ]]; then
	iface="$(ip -4 route show default 2>/dev/null | awk '{ for (i = 1; i < NF; i++) if ($i == "dev") { print $(i + 1); exit } }')"
	[[ -n $iface ]] || die "no default route; pass --iface"
fi
if [[ -v SHAPE_SUDO ]]; then sudo_="$SHAPE_SUDO"; elif ((EUID == 0)); then sudo_=""; else sudo_="sudo"; fi

rate_of() { case "$1" in lan) echo none ;; fibre) echo 100 ;; cable) echo 20 ;; *) return 1 ;; esac; }

# has_root: a tbf or netem root qdisc is installed (the kernel default is not ours).
has_root() { tc qdisc show dev "$iface" 2>/dev/null | grep -Eq '^qdisc (tbf|netem) [0-9a-f]*: root'; }

clear_() {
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
	[[ $rate == none ]] && rate=none || rate="${rate}mbit"
	printf 'SHAPE %s rate=%s delay_ms=%s iface=%s\n' "$name" "$rate" "$delay_ms" "$iface"
}

apply() {
	local rate burst
	rate="$(rate_of "$profile")" || die "unknown profile '$profile' (lan, fibre, cable)"
	if [[ $rate == none ]]; then
		clear_
		if ((delay > 0)); then
			$sudo_ tc qdisc replace dev "$iface" root netem delay "${delay}ms" limit 100000 || die "tc netem on $iface failed"
		fi
	else
		# burst: 1% of a second at the rate, at least 64 KB so GSO packets pass.
		burst=$((rate * 1000000 / 8 / 100))
		((burst < 65536)) && burst=65536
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
	-h | --help | help) usage ;;
	*) usage >&2; exit 1 ;;
esac
