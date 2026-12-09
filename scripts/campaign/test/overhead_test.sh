#!/usr/bin/env bash
# shellcheck disable=SC2317,SC2015  # rows run in subshells; cleanup from a trap
# The overhead.sh case table on the fake lab (test/fakelab.sh): what reaches
# pc00, what runs there, what comes back under $LAB/raw/overhead, and how a
# failure is reported. pc00's python and pipedpeer are stand-ins; the
# measuring script overhead_meas.py runs for real on a tiny task. One ok/FAIL
# line per row; ends "PASS <k>/<k>".

set -euo pipefail

REPO="$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)"
CAMP="$REPO/scripts/campaign"
OH="$CAMP/overhead.sh"
STATE="${XDG_STATE_HOME:-$HOME/.local/state}/pipedpeer"
mkdir -p "$STATE"
# shellcheck source=/dev/null
source "$CAMP/test/fakelab.sh"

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
	d="$(mktemp -d "$STATE/campaign-overhead-test.XXXXXX")"
	mkdir -p "$d/home"
	dirs+=("$d")
	printf '%s\n' "$d"
}

# row_setup <dir>: 3-PC fake lab; pipedpeer and pc00's python are stand-ins
# that log what they were asked; a 4-item task instead of the 48-item one.
row_setup() {
	local dir="$1"
	cd "$REPO"
	fakelab_init "$dir" 3 || exit 90
	export HOME="$dir/home" LAB_RESULTS="$dir" LAB_RETRY_SLEEP=0.2 LAB_POLL_S=1 OVERHEAD_COLD_GAP_S=0
	export OVERHEAD_DAEMON_MATCH=__no_such_daemon__
	cat >"$dir/bin/pipedpeer" <<'EOF'
#!/usr/bin/env bash
log="$FAKELAB_DIR/pipedpeer.log"
case "$1" in
	stop | start) echo "$1 $(basename "$HOME")" >>"$log"; exit 0 ;;
	run)
		shift; a=()
		while (($#)); do case "$1" in -e | --distribute) shift 2 ;; *) a+=("$1"); shift ;; esac; done
		echo "run $(basename "$HOME") ${a[*]}" >>"$log"
		jd="$HOME/.local/share/pipedpeer/jobs/job-$(date +%s%N)"
		mkdir -p "$jd"
		rc=0; python3 "${a[@]}" || rc=$?
		printf '{"total_ns": 1500000000, "script_ns": 1200000000, "steps": [{"step": "env_send", "dur_ns": 40000000}]}\n' >"$jd/steps.json"
		exit "$rc" ;;
esac
exit 2
EOF
	cat >"$dir/bin/fakepy" <<'EOF'
#!/usr/bin/env bash
echo "py $* commit=${PP_BENCH_COMMIT:-} pythonpath=${PYTHONPATH:-}" >>"$FAKELAB_DIR/py.log"
if [[ "$*" == *"-m pip install"* ]]; then mkdir -p "$HOME/pipedpeer-lab/overhead/pylib/scipy"; exit 0; fi
if [[ "${1:-}" == tree/bench/interception-startup/run.py ]]; then
	echo "round 1/45 (warm-up)" >&2
	[[ -f "$FAKELAB_DIR/interception-fails" ]] && { echo "interception: boom" >&2; exit 1; }
	[[ -f tree/bench/interception-startup/run.py && -f tree/src/internal/nixgen/shim/sitecustomize.py && -f tree/docs/benchmarks/workloads/pool_idle.py ]] || { echo "tree incomplete" >&2; exit 3; }
	mkdir -p tree/docs/benchmarks/raw tree/docs/paper/ccpe/generated
	echo '{"repeat": 40}' >tree/docs/benchmarks/raw/interception-startup.json
	echo md >tree/docs/benchmarks/interception-startup.md
	echo tex >tree/docs/paper/ccpe/generated/interception.tex
	exit 0
fi
exec python3 "$@"
EOF
	chmod +x "$dir/bin/pipedpeer" "$dir/bin/fakepy"
	export OVERHEAD_PY="$dir/bin/fakepy"
	printf 'from multiprocessing import Pool\n\ndef work(i):\n    return i\n\nif __name__ == "__main__":\n    with Pool(1) as p:\n        print("SPLIT-OK", len(p.map(work, range(4))))\n' >"$dir/task.py"
	export OVERHEAD_TASK="$dir/task.py"
}

jl() { # jl <file> <python expr over the list r>: evaluates over the JSON lines
	python3 - "$1" "$2" <<'PY'
import json, sys
r = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
print(eval(sys.argv[2]))
PY
}

# --- the whole measurement on a 3-PC set ------------------------------------
(d=$(newdir)
row_setup "$d"
out="$(bash "$OH" --repeat 40 --rounds 2 --cold 2 2>"$d/err")" || pnote "exit $?: $(tail -3 "$d/err")"
grep -q '^OVERHEAD interception=ok run-overhead=ok' <<<"$out" || pnote "summary: $out"
[[ -f $d/pc00/pipedpeer-lab/overhead/tree/bench/interception-startup/run.py ]] || pnote "run.py not on pc00"
[[ -e $d/pc01/pipedpeer-lab/overhead ]] && pnote "pc01 got the overhead tree"
grep -q 'run.py --worktree --repeat 40 ' "$d/py.log" || pnote "interception args: $(grep run.py "$d/py.log")"
grep -q 'run.py .*commit=[0-9a-f]\{7\}' "$d/py.log" || pnote "no commit handed to run.py"
for f in raw/overhead/interception/interception-startup.json raw/overhead/interception/interception-startup.md raw/overhead/interception/interception.tex raw/overhead/interception/run.log raw/overhead/meta.txt; do
	[[ -s $d/$f ]] || pnote "missing $f"
done
j="$d/raw/overhead/run-overhead/run-overhead.jsonl"
[[ -s $j ]] || pnote "no run-overhead.jsonl"
[[ "$(jl "$j" 'sorted((x["tag"], x["arm"]) for x in r)')" == "[('cold', 'force'), ('cold', 'force'), ('warm', 'auto'), ('warm', 'auto'), ('warm', 'force'), ('warm', 'force'), ('warm', 'local'), ('warm', 'local'), ('warm', 'plain'), ('warm', 'plain')]" ]] || pnote "records: $(jl "$j" '[(x["tag"], x["arm"]) for x in r]')"
[[ "$(jl "$j" 'all(x["rc"] == 0 for x in r)')" == True ]] || pnote "a run failed: $(jl "$j" '[(x["arm"], x["rc"]) for x in r]')"
[[ "$(jl "$j" 'all("total" in x for x in r if x["arm"] != "plain")')" == True ]] || pnote "steps.json fields missing"
for pc in pc00 pc01 pc02; do
	[[ "$(grep -c "^start $pc$" "$d/pipedpeer.log")" == 2 ]] || pnote "$pc restarted $(grep -c "^start $pc$" "$d/pipedpeer.log") times, want 2"
done
verdict "overhead.sh: tree staged on pc00 only, run.py --worktree --repeat 40 with the commit, its outputs + log pulled; 2 rounds x 4 arms + 2 cold force runs after every daemon restarted, JSON lines pulled")

# --- interception fails: run-overhead still measured, the failure said ------
(d=$(newdir)
row_setup "$d"
touch "$d/interception-fails"
rc=0
out="$(bash "$OH" --repeat 3 --rounds 1 --cold 1 2>"$d/err")" || rc=$?
((rc != 0)) || pnote "exit 0 although the interception run failed"
grep -q '^OVERHEAD interception=failed run-overhead=ok' <<<"$out" || pnote "summary: $out"
grep -q 'interception: boom' "$d/raw/overhead/interception/run.log" 2>/dev/null || pnote "the failed run's log was not pulled"
[[ -s $d/raw/overhead/run-overhead/run-overhead.jsonl ]] || pnote "run-overhead not measured"
verdict "interception fails: run-overhead still measured, OVERHEAD says interception=failed, exit non-zero, the log pulled")

# --- a bad argument -----------------------------------------------------------
(d=$(newdir)
row_setup "$d"
rc=0
bash "$OH" --rounds >"$d/out" 2>&1 || rc=$?
((rc == 2)) || pnote "exit $rc, want 2"
grep -q -- '--rounds needs a number' "$d/out" || pnote "message: $(head -2 "$d/out")"
rc=0
bash "$OH" --bogus >"$d/out" 2>&1 || rc=$?
((rc == 2)) && grep -q 'unknown argument --bogus' "$d/out" || pnote "--bogus: exit $rc, $(head -2 "$d/out")"
[[ -e $d/pc00/pipedpeer-lab/overhead ]] && pnote "staged despite a bad argument"
verdict "a bad argument: exit 2 with a message, nothing staged")

# --- overhead_meas.py on its own: one record per arm, no daemon is no crash --
(d=$(newdir)
row_setup "$d"
mkdir -p "$d/sd" && cp "$OVERHEAD_TASK" "$d/sd/task.py"
python3 "$CAMP/overhead_meas.py" --daemon-match __no_such_daemon__ --workdir "$d/sd" --plain-python "$(command -v python3)" --rounds 1 --tag t plain local force auto >"$d/m.jsonl" 2>"$d/err" || pnote "exit $?: $(tail -2 "$d/err")"
[[ "$(jl "$d/m.jsonl" '[x["arm"] for x in r]')" == "['plain', 'local', 'force', 'auto']" ]] || pnote "arms: $(cat "$d/m.jsonl")"
[[ "$(jl "$d/m.jsonl" 'all(x["daemon_cpu"] is None and x["rc"] == 0 and x["round"] == 1 for x in r)')" == True ]] || pnote "records: $(cat "$d/m.jsonl")"
grep -q 'no pipedpeer daemon' "$d/err" || pnote "missing daemon not said"
verdict "overhead_meas.py: one JSON line per arm and round; no daemon -> daemon_cpu null, said once")

n="$(grep -c . "$RESULTS" || true)"
nb="$(grep -c bad "$RESULTS" || true)"
if ((nb == 0 && n > 0)); then
	printf 'PASS %d/%d\n' "$n" "$n"
	exit 0
fi
printf 'FAIL %d of %d rows\n' "$nb" "$n"
exit 1
