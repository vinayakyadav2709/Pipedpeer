#!/usr/bin/env bash
# shellcheck disable=SC2317,SC2015,SC1090,SC2034,SC2030,SC2031  # rows run in subshells; cleanup from a trap
# The S9b case table for calibrate.sh on the fake lab. The "plain" venv python
# on pc00 is a stub that sleeps CAL_STUB_S seconds (or fails), so the measured
# seconds come from the real t0/t1 files of real detached runs, not from a
# hook in the script. One ok/FAIL line per row; ends "PASS <k>/<k>".

set -euo pipefail

REPO="$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)"
CAL="$REPO/scripts/campaign/calibrate.sh"
STATE="${XDG_STATE_HOME:-$HOME/.local/state}/pipedpeer"
mkdir -p "$STATE"
# shellcheck source=/dev/null
source "$REPO/scripts/campaign/test/fakelab.sh"

RESULTS="$(mktemp)"
problems=()
dirs=()
cleanup() {
	local d
	if [[ "${LAB_TEST_KEEP:-0}" != 1 ]]; then
		for d in "${dirs[@]}"; do rm -rf "$d"; done
	fi
	rm -f "$RESULTS"
}
trap cleanup EXIT
ok() { echo ok >>"$RESULTS"; printf 'ok   %s\n' "$1"; }
bad() { echo bad >>"$RESULTS"; printf 'FAIL %s%s\n' "$1" "${2:+ -- $2}"; }
pnote() { problems+=("$*"); }
verdict() {
	if ((${#problems[@]} == 0)); then ok "$1"; else bad "$1" "${problems[*]}"; fi
	problems=()
}
newdir() {
	local d
	d="$(mktemp -d "$STATE/campaign-cal-test.XXXXXX")"
	mkdir -p "$d/home"
	dirs+=("$d")
	printf '%s\n' "$d"
}
row_setup() { # row_setup <dir> <python stub body>
	local dir="$1"
	cd "$REPO"
	fakelab_init "$dir" 2 || exit 90
	export HOME="$dir/home" LAB_RESULTS="$dir" LAB_RETRY_SLEEP=0.2 LAB_POLL_S=1
	# the usable-CPU probe on the fake PCs: 8 CPUs, no cgroup quota (fixture)
	mkdir -p "$dir/cg"
	echo "0::/lab" >"$dir/proc-cgroup"
	export PP_NPROC=8 PP_CG_ROOT="$dir/cg" PP_PROC_CGROUP="$dir/proc-cgroup"
	mkdir -p "$dir/pc00/pipedpeer-lab/venv/bin"
	printf '#!/usr/bin/env bash\n%s\n' "$2" >"$dir/pc00/pipedpeer-lab/venv/bin/python"
	chmod +x "$dir/pc00/pipedpeer-lab/venv/bin/python"
}

# --- the arithmetic: pure rows -------------------------------------------------
(
source "$CAL"
set +e
got="$(calibrate_scale 48 30 120)"
[[ "$got" == 192 ]] || pnote "30 s at 48 items, target 120 -> [$got], want 192"
got="$(calibrate_scale 48 240 120)"
[[ "$got" == 24 ]] || pnote "240 s at 48, target 120 -> [$got], want 24"
if calibrate_scale 48 0 120 >/dev/null 2>&1; then pnote "measured 0 s was accepted"; fi
if calibrate_scale 48 "" 120 >/dev/null 2>&1; then pnote "empty measurement was accepted"; fi
if calibrate_scale 48 abc 120 >/dev/null 2>&1; then pnote "non-numeric measurement was accepted"; fi
verdict "calibrate_scale: 30 s at 48 items, target 120 -> 192; 0 s / empty / junk -> error"
)

# --- the sweep keys: pure rows ----------------------------------------------------
key() { sed -n "s/^$1=//p" <<<"$2"; }
(
source "$CAL"
set +e
got="$(calibrate_sweep_keys 120 8 48 30)"
[[ "$(key SWEEP_TOTAL_MS "$got")" == 960000 ]] || pnote "total: $got"
[[ "$(key SWEEP_DATA_ITEMS "$got")" == 64 ]] || pnote "data items: $got"
[[ "$(key SWEEP_DATA_TASK_MS "$got")" == 2000 ]] || pnote "data ms: $got"
[[ "$(key NOOP_ITEMS "$got")" == 50000 ]] || pnote "noop: $got"
[[ "$(key LAT_CALLS "$got")" == 1000 ]] || pnote "lat: $got"
[[ "$(key ELASTIC_ITEMS "$got")" == 153600 ]] || pnote "elastic: $got"
[[ "$(key ELASTIC_TASK_MS "$got")" == 100 ]] || pnote "elastic ms: $got"
[[ "$(key FILEIO_FILES "$got")" == 4096 ]] || pnote "files: $got"
[[ "$(key FILEIO_FILE_KB "$got")" == 64 ]] || pnote "kb: $got"
[[ "$(key SWEEP_ITERS_PER_MS "$got")" == 12 ]] || pnote "iters: $got"
verdict "sweep keys: target 120, 8 cores, W1 48 items in 30 s"
)
(
source "$CAL"
set +e
got="$(calibrate_sweep_keys 5 8 48 30)"
[[ "$(key SWEEP_TOTAL_MS "$got")" == 40000 ]] || pnote "total: $got"
[[ "$(key SWEEP_DATA_ITEMS "$got")" == 8 ]] || pnote "data items: $got"
[[ "$(key SWEEP_DATA_TASK_MS "$got")" == 200 ]] || pnote "data ms: $got"
[[ "$(key NOOP_ITEMS "$got")" == 2000 ]] || pnote "noop: $got"
[[ "$(key LAT_CALLS "$got")" == 50 ]] || pnote "lat: $got"
[[ "$(key FILEIO_FILES "$got")" == 256 ]] || pnote "files: $got"
verdict "sweep keys: target 5 picks the small sizes"
)
(
source "$CAL"
set +e
got="$(calibrate_sweep_keys 120 8 48 100000)"
[[ "$(key SWEEP_ITERS_PER_MS "$got")" == 1 ]] || pnote "iters: $got"
if calibrate_sweep_keys 120 8 48 0 >/dev/null 2>&1; then pnote "0 s measurement accepted"; fi
verdict "sweep keys: very slow W1 floors at 1 iteration per ms; 0 s is an error"
)

# --- real detached runs on the fake lab -----------------------------------------
(d=$(newdir)
row_setup "$d" 'sleep 1; echo ran'
out="$(bash "$CAL" --target 2 2>"$d/err")" || pnote "calibrate failed: $(tail -3 "$d/err")"
[[ -s "$d/sizes.env" ]] || pnote "no sizes.env"
w1="$(sed -n 's/^W1_ITEMS=//p' "$d/sizes.env")"
# measured is about 1.0-1.9 s (ssh and process start add to the 1 s sleep) -> 48*2/m.
# The lower bound 24 (m up to 4 s) is the loaded-machine allowance: a busy host
# stretches process start, and 40 (m 2.4 s) failed there without a code fault.
# The upper bound 100 (m < 0.96 s) still catches a measurement that skips the sleep.
[[ "$w1" =~ ^[0-9]+$ ]] && ((w1 >= 24 && w1 <= 100)) || pnote "W1_ITEMS=$w1 not near 48*2/1.x"
for k in BENCH_PROCS W1_WEAK_PER_PC W2_ITEMS W3_TREES T1_EPOCHS SWEEP_ITERS_PER_MS SWEEP_TOTAL_MS SWEEP_DATA_ITEMS SWEEP_DATA_TASK_MS NOOP_ITEMS LAT_CALLS ELASTIC_TASK_MS ELASTIC_ITEMS FILEIO_FILES FILEIO_FILE_KB; do
	grep -q "^$k=[0-9]" "$d/sizes.env" || pnote "sizes.env lacks $k"
done
grep -q '^BENCH_PROCS=8$' "$d/sizes.env" || pnote "BENCH_PROCS not pc00's nproc 8"
grep -q '^# sweep keys derived from the W1 run$' "$d/sizes.env" || pnote "missing sweep comment"
[[ "$(grep -c '^# calibrated .* plain=\|^# calibrated .* plain [A-Z0-9]*=' "$d/sizes.env")" == 4 ]] || pnote "want 4 measured-seconds comments: $(grep '#' "$d/sizes.env")"
verdict "calibrate on the fake lab writes sizes.env with measured seconds as comments")

# BENCH_PROCS is what pc00 can use (cgroup quota, affinity), not its nproc;
# GCP's hosts.tsv has 3 columns only
(d=$(newdir)
row_setup "$d" 'sleep 1; echo ran'
export PP_NPROC=16
mkdir -p "$d/cg/lab"
echo "200000 100000" >"$d/cg/lab/cpu.max"
bash "$CAL" --target 2 >/dev/null 2>"$d/err" || pnote "calibrate failed: $(tail -3 "$d/err")"
grep -q '^BENCH_PROCS=2$' "$d/sizes.env" 2>/dev/null || pnote "quota 2 under nproc 16: $(grep BENCH_PROCS "$d/sizes.env" 2>/dev/null)"
verdict "pc00 capped at 2 CPUs (cpu.max) on a 16-thread host: BENCH_PROCS=2")

(d=$(newdir)
row_setup "$d" 'sleep 1; echo ran'
export PP_NPROC=4
awk -F'\t' -v OFS='\t' '/^#/ { print "#id", "ip", "user"; next } { print $1, $2, $3 }' "$d/hosts.tsv" >"$d/h.tmp" && mv "$d/h.tmp" "$d/hosts.tsv"
bash "$CAL" --target 2 >/dev/null 2>"$d/err" || pnote "calibrate failed: $(tail -3 "$d/err")"
grep -q '^BENCH_PROCS=4$' "$d/sizes.env" 2>/dev/null || pnote "3-column hosts.tsv, probe 4: $(grep BENCH_PROCS "$d/sizes.env" 2>/dev/null)"
verdict "hosts.tsv with id, ip, user only (GCP hosts.sh): BENCH_PROCS from the probe")

(d=$(newdir)
row_setup "$d" 'sleep 1; echo ran'
export PP_NPROC=junk
bash "$CAL" --target 2 >/dev/null 2>"$d/err" || pnote "calibrate failed: $(tail -3 "$d/err")"
grep -q '^BENCH_PROCS=8$' "$d/sizes.env" 2>/dev/null || pnote "probe unreadable, nproc 8 in hosts.tsv: $(grep BENCH_PROCS "$d/sizes.env" 2>/dev/null)"
grep -q 'usable CPU' "$d/campaign.log" 2>/dev/null || pnote "the probe failure is not logged"
verdict "probe unreadable: falls back to hosts.tsv nproc, logged")

(d=$(newdir)
row_setup "$d" 'echo boom >&2; exit 1'
rc=0
bash "$CAL" --target 2 >"$d/out" 2>"$d/err" || rc=$?
((rc != 0)) || pnote "a failed plain run exited 0"
[[ ! -e "$d/sizes.env" ]] || pnote "sizes.env written after a failed run"
grep -q 'exited 1' "$d/campaign.log" || pnote "failure not logged: $(tail -2 "$d/campaign.log")"
verdict "failed plain run -> error, no sizes.env")

(d=$(newdir)
row_setup "$d" 'sleep 1'
printf 'W1_ITEMS=7\n' >"$d/sizes.env"
rc=0
bash "$CAL" --target 2 >"$d/out" 2>"$d/err" || rc=$?
((rc != 0)) || pnote "overwrite without --force exited 0"
[[ "$(cat "$d/sizes.env")" == "W1_ITEMS=7" ]] || pnote "sizes.env changed without --force"
[[ ! -s "$d/units.log" ]] || pnote "runs were started although the file exists"
rc=0
bash "$CAL" --target 2 --force >"$d/out" 2>"$d/err" || rc=$?
((rc == 0)) || pnote "--force failed: $(tail -3 "$d/err")"
grep -q '^BENCH_PROCS=' "$d/sizes.env" && grep -q '^# calibrated' "$d/sizes.env" || pnote "--force did not rewrite sizes.env"
verdict "existing sizes.env refused unchanged; --force rewrites with comments")

nrows=$(wc -l <"$RESULTS")
nfail=$(grep -c '^bad$' "$RESULTS" || true)
if ((nfail == 0 && nrows > 0)); then printf 'PASS %d/%d\n' "$nrows" "$nrows"; exit 0; fi
printf 'FAIL %d of %d rows\n' "$nfail" "$nrows"
exit 1
