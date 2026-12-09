#!/usr/bin/env bash
# Case table for E24 (unit S1): the scale experiment driver, on the fake lab.
#  1 --dry-run over N in {2,4}, cable at 4 -> every (N, profile, workload, system) once, plain once, no ssh
#  2 NOOP -> the Pipedpeer arm is pipedpeer-force (never auto); row written
#  3 grow in place: N=2 then N=4 on the same lab -> the N=2 peers are reused (first n of
#    hosts.tsv), no run repeated, plain run once, rows for both N kept
#  4 COLD -> before the Pipedpeer run its peers' daemons stop and their closure caches are
#    purged (e19.sh purge); Ray and Dask start fresh (cluster down, then up with that system
#    alone); join_s >= wall_s on COLD rows, empty elsewhere
#  5 missing receipt on a Pipedpeer arm -> no row, logged; missing record -> no row, logged
#  6 --estimate over budget -> cut 1 cable at N=16, then cut 2 N=4 repeats 3 -> 2, new total
#  7 WEAK has no reference -> result_ok by the majority checksum per N
#  8 set PCs that are not the first n of hosts.tsv -> stops before any run, named in BLOCKERS.md
#  9 Ctrl-C mid-profile -> shape clear on every PC; cluster down
set -euo pipefail

REPO="$(git -C "$(dirname "${BASH_SOURCE[0]}")" rev-parse --show-toplevel)"
CAMP="$REPO/scripts/campaign"
STATE="${XDG_STATE_HOME:-$HOME/.local/state}/pipedpeer"
mkdir -p "$STATE"
# fakelab_init twice in one shell must start from the real PATH (traps 2026-11-09)
ORIG_PATH="$PATH"
pass=0; failed=0; problems=()

DIRS_FILE="$(mktemp)"
cleanup() {
  local d
  while IFS= read -r d; do
    [[ -n "$d" ]] || continue
    rm -rf "$d"
  done <"$DIRS_FILE"
  rm -f "$DIRS_FILE"
}
trap cleanup EXIT
trap 'exit 130' INT TERM

ok() { pass=$((pass + 1)); echo "ok   $1"; }
bad() { failed=$((failed + 1)); echo "FAIL $1 -- $2"; }
pnote() { problems+=("$*"); }
verdict() {
  if ((${#problems[@]} == 0)); then ok "$1"; else bad "$1" "${problems[*]}"; fi
  problems=()
}
newdir() {
  local d
  d="$(mktemp -d "$STATE/e-e24-test.XXXXXX")"
  echo "$d" >>"$DIRS_FILE"
  echo "$d"
}

# shellcheck source=/dev/null
source "$CAMP/test/fakelab.sh"

# setup_lab <dir> <n>: n fake PCs with pipedpeer/python/shape.sh stubs that log
# to <dir>/events.log, a sizes.env, sets.tsv (scale = all n PCs, zone) and
# profiles.tsv (lan).
setup_lab() {
  local dir="$1" n="$2" i pc v="$1/verif" pcs=""
  PATH="$ORIG_PATH"
  fakelab_init "$dir" "$n" || exit 90
  mkdir -p "$v" "$dir/fakestore"
  export HOME="$dir/home" LAB_RESULTS="$dir" LAB_RETRY_SLEEP=0.2 LAB_POLL_S=1
  export CLUSTER_SH="$v/cluster.sh" METRICS_SH="$v/metrics.sh" UPLOAD_SH="$v/upload.sh"
  export E19_SYS_STORE="$dir/fakestore" E19_LAB_STATE="$dir/no-lab-state"
  export PATH="$v:$PATH"
  unset E24_N_PEERS E24_NS E24_CABLE_NS E23_RAY_GUARD
  cat >"$v/pipedpeer" <<'EOF'
#!/usr/bin/env bash
[[ -n "${FAKELAB_DIR:-}" ]] || { echo "pipedpeer stub: no FAKELAB_DIR" >&2; exit 97; }
me="$(basename "$HOME")"
case "${1:-}" in
  run)
    printf '%s run %s\n' "$me" "$*" >>"$FAKELAB_DIR/events.log"
    if [[ -n "${FAKE_RUN_SLEEP:-}" ]]; then sleep "$FAKE_RUN_SLEEP" & wait $!; fi
    case "$*" in
      *noop_map.py*) echo "NOOP-OK items=10 seconds=1.0000 tasks_per_s=10.0000" ;;
      *) echo "SWEEP-OK items=10 seconds=1.0000 checksum=5.000000" ;;
    esac
    jd="$HOME/.local/share/pipedpeer/jobs/$(date +%s%N)"; mkdir -p "$jd"
    if [[ -f "$FAKELAB_DIR/receipt.json" ]]; then cp "$FAKELAB_DIR/receipt.json" "$jd/receipt.json"; fi ;;
  jobs) echo '{"run_id":"x","steps":[]}' ;;
  status) echo "pipedpeer stub status" ;;
  stop | start) printf '%s pipedpeer %s\n' "$me" "$1" >>"$FAKELAB_DIR/events.log" ;;
  *) echo "pipedpeer stub: unknown call: $*" >&2; exit 64 ;;
esac
EOF
  chmod +x "$v/pipedpeer"
  cat >"$v/cluster.sh" <<'EOF'
#!/usr/bin/env bash
[[ -n "${FAKELAB_DIR:-}" ]] || { echo "cluster stub: no FAKELAB_DIR" >&2; exit 97; }
printf 'cluster %s\n' "$*" >>"$FAKELAB_DIR/events.log"
case "${1:-}" in up) mkdir -p "$LAB_RESULTS/logs/cluster-$2" ;; esac
EOF
  chmod +x "$v/cluster.sh"
  for s in metrics upload; do
    printf '#!/usr/bin/env bash\nexit 0\n' >"$v/$s.sh"
    chmod +x "$v/$s.sh"
  done
  printf '#!/usr/bin/env bash\nexit 0\n' >"$v/systemctl"
  chmod +x "$v/systemctl"
  for ((i = 0; i < n; i++)); do
    pc="$(printf 'pc%02d' "$i")"
    pcs+="${pcs:+,}$pc"
    mkdir -p "$dir/$pc/pipedpeer-lab/runs" "$dir/$pc/pipedpeer-lab/venv/bin" "$dir/$pc/pipedpeer-lab/work/baselines"
    cp "$REPO/scripts/campaign/stamp.py" "$dir/$pc/pipedpeer-lab/work/stamp.py"
    cat >"$dir/$pc/pipedpeer-lab/venv/bin/python" <<'PY'
#!/usr/bin/env bash
printf '%s python %s\n' "$(basename "$HOME")" "$*" >>"$FAKELAB_DIR/events.log"
if [[ -n "${FAKE_RUN_SLEEP:-}" ]]; then sleep "$FAKE_RUN_SLEEP" & wait $!; fi
case "$*" in
  *noop*) echo "NOOP-OK items=10 seconds=1.0000 tasks_per_s=10.0000" ;;
  *) echo "SWEEP-OK items=10 seconds=1.0000 checksum=5.000000" ;;
esac
PY
    chmod +x "$dir/$pc/pipedpeer-lab/venv/bin/python"
    cat >"$dir/$pc/pipedpeer-lab/shape.sh" <<'SH'
#!/usr/bin/env bash
me="$(basename "$HOME")"
printf '%s shape %s\n' "$me" "$*" >>"$FAKELAB_DIR/events.log"
case "${1:-}" in
  apply) echo "${2:-}" >"$HOME/.shape" ;;
  clear) rm -f "$HOME/.shape" ;;
  show) p="$(cat "$HOME/.shape" 2>/dev/null || echo none)"; echo "SHAPE $p rate=none delay_ms=0 iface=eth0" ;;
esac
SH
  done
  printf 'BENCH_PROCS=4\nSWEEP_ITERS_PER_MS=10\n' >"$dir/sizes.env"
  printf 'set\tpcs\tlayout\nscale\t%s\tzone\n' "$pcs" >"$dir/sets.tsv"
  printf 'profile\tdelay_ms\nlan\t0\n' >"$dir/profiles.tsv"
  : >"$dir/events.log"
  printf '{"remote_items":12,"local_items":4,"by_where":{"peer:pc01":6,"peer:pc02":6,"local":4},"parts":[]}' >"$dir/receipt.json"
}

csv_col() { # csv_col <file> <run_id> <column name>
  python3 - "$@" <<'PY'
import csv, os, sys
rows = csv.DictReader(open(sys.argv[1])) if os.path.exists(sys.argv[1]) else []
for r in rows:
    if r["run_id"] == sys.argv[2]:
        print(r[sys.argv[3]])
        break
else:
    print("NO-ROW")
PY
}

E24_HEADER='set,n_peers,profile,workload,system,repeat,wall_s,result_ok,run_id,gate_choice,remote_items,local_items,join_s,emulated,git_commit,pp_version'

# ---- Case 1: dry run of the block
d="$(newdir)"
setup_lab "$d" 5
cat >"$d/verif/ssh" <<'EOF'
#!/usr/bin/env bash
echo "ssh reached in a dry run" >>"$FAKELAB_DIR/ssh-reached"
exit 255
EOF
chmod +x "$d/verif/ssh"
out="$(cd "$REPO" && E24_NS="2 4" E24_CABLE_NS=4 E24_BUDGET_H=1000 bash "$CAMP/e24.sh" --dry-run 2>&1)" || pnote "dry exit $?: $(tail -3 <<<"$out")"
runs="$(grep -c '^RUN ' <<<"$out" || true)"
uniq_runs="$({ grep '^RUN ' <<<"$out" || true; } | sort -u | wc -l)"
[[ "$runs" == "$uniq_runs" ]] || pnote "duplicate RUN lines ($runs vs $uniq_runs unique)"
# (N, profile) = (2, lan), (4, lan), (4, cable); arms NOOP 3, WEAK 4, STRONG 4 + plain once, COLD 3
want=$((3 * (3 + 4 + 4 + 3) + 1))
[[ "$runs" == "$want" ]] || pnote "RUN lines $runs, want $want"
[[ "$(grep -c '^RUN .* STRONG plain$' <<<"$out" || true)" == 1 ]] || pnote "plain not exactly once"
grep -q '^RUN 4 cable COLD dask$' <<<"$out" || pnote "no cable COLD dask at N=4"
grep -q '^RUN 2 cable ' <<<"$out" && pnote "cable at N=2"
grep -q '^E24-ESTIMATE ' <<<"$out" || pnote "no estimate line"
[[ ! -e "$d/ssh-reached" ]] || pnote "ssh reached"
verdict "dry run: every (N, profile, workload, system) once, plain once, no ssh"

# ---- Case 2: NOOP's Pipedpeer arm is forced
grep -qE '^RUN [0-9]+ [a-z]+ NOOP pipedpeer$' <<<"$out" && pnote "auto pipedpeer arm on NOOP in the plan"
grep -q '^RUN 2 lan NOOP pipedpeer-force$' <<<"$out" || pnote "no forced NOOP arm in the plan"
d="$(newdir)"
setup_lab "$d" 3
out="$(cd "$REPO" && E24_N_PEERS=2 E24_NS=2 bash "$CAMP/e24.sh" --workloads NOOP --repeats 1 --warmup 0 2>&1)" || pnote "e24 exit $?: $(tail -5 <<<"$out")"
ev="$d/events.log"
grep -q 'pc00 run run --distribute force .*noop_map.py' "$ev" || pnote "no forced noop run: $(grep ' run ' "$ev" | head -2)"
grep ' run run ' "$ev" | grep -v -- '--distribute force' | grep -q noop && pnote "an unforced pipedpeer NOOP run"
csv="$d/analysis-input/e24.csv"
head -1 "$csv" | grep -qx "$E24_HEADER" || pnote "header: $(head -1 "$csv" 2>/dev/null)"
id="E24-zone-scale-lan-NOOP-pipedpeer-force-n3-r1"
[[ "$(csv_col "$csv" "$id" n_peers)" == 2 ]] || pnote "n_peers [$(csv_col "$csv" "$id" n_peers)]"
[[ "$(csv_col "$csv" "$id" result_ok)" == 1 ]] || pnote "result_ok [$(csv_col "$csv" "$id" result_ok)]"
[[ "$(csv_col "$csv" "$id" gate_choice)" == distributed ]] || pnote "gate_choice [$(csv_col "$csv" "$id" gate_choice)]"
[[ "$(csv_col "$csv" "E24-zone-scale-lan-NOOP-ray-n3-r1" gate_choice)" == "" ]] || pnote "ray has a gate_choice"
[[ "$(csv_col "$csv" "E24-zone-scale-lan-NOOP-ray-n3-r1" join_s)" == "" ]] || pnote "NOOP has a join_s"
verdict "NOOP: the Pipedpeer arm is pipedpeer-force"

# ---- Case 3: grow in place
d="$(newdir)"
setup_lab "$d" 5
ev="$d/events.log"
o1="$(cd "$REPO" && E24_N_PEERS=2 E24_NS="2 4" bash "$CAMP/e24.sh" --workloads STRONG --repeats 1 --warmup 0 2>&1)" || pnote "pass N=2 exit $?: $(tail -5 <<<"$o1")"
o2="$(cd "$REPO" && E24_N_PEERS=4 E24_NS="2 4" bash "$CAMP/e24.sh" --workloads STRONG --repeats 1 --warmup 0 2>&1)" || pnote "pass N=4 exit $?: $(tail -5 <<<"$o2")"
grep -q '^cluster up 3' "$ev" || pnote "no cluster up 3"
grep -q '^cluster up 5' "$ev" || pnote "no cluster up 5"
# the reference run and the one plain repeat; none at N=4
[[ "$(grep -c '^pc00 python sweep_map.py' "$ev" || true)" == 2 ]] || pnote "plain sweep runs: $(grep -c '^pc00 python sweep_map.py' "$ev" || true), want 2 (reference + 1 repeat)"
python3 - "$d/runs.jsonl" <<'PY' || pnote "run ids repeated or hosts not grown in place"
import collections, json, sys
recs = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
ids = collections.Counter(r["run_id"] for r in recs)
assert all(c == 1 for c in ids.values()), ids
h5 = [r["hosts"] for r in recs if r["run_id"] == "E24-zone-scale-lan-STRONG-pipedpeer-n5-r1"][0]
h3 = [r["hosts"] for r in recs if r["run_id"] == "E24-zone-scale-lan-STRONG-pipedpeer-n3-r1"][0]
assert h5[:3] == h3 == ["pc00", "pc01", "pc02"], (h3, h5)
assert sum(1 for r in recs if r["system"] == "plain" and r["experiment"].startswith("E24")) == 1
PY
csv="$d/analysis-input/e24.csv"
[[ "$(csv_col "$csv" E24-zone-scale-lan-STRONG-pipedpeer-n3-r1 n_peers)" == 2 ]] || pnote "N=2 row lost"
[[ "$(csv_col "$csv" E24-zone-scale-lan-STRONG-pipedpeer-n5-r1 n_peers)" == 4 ]] || pnote "N=4 row missing"
[[ "$(csv_col "$csv" E24-zone-scale-lan-STRONG-plain-n1-r1 n_peers)" == 0 ]] || pnote "plain n_peers not 0"
verdict "grow in place: same first peers, nothing repeated, plain once"

# ---- Case 4: COLD purges first
d="$(newdir)"
setup_lab "$d" 3
for pc in pc01 pc02; do mkdir -p "$d/$pc/.local/share/pipedpeer/work/nar-cache/x"; done
out="$(cd "$REPO" && E24_N_PEERS=2 E24_NS=2 bash "$CAMP/e24.sh" --workloads COLD --repeats 1 --warmup 0 2>&1)" || pnote "e24 exit $?: $(tail -5 <<<"$out")"
ev="$d/events.log"
python3 - "$ev" <<'PY' || pnote "COLD order wrong: $(grep -E 'cluster|pipedpeer (stop|start)| run run |baselines' "$ev" | tr '\n' '|')"
import sys
ev = [l.rstrip("\n") for l in open(sys.argv[1])]
def first(pred):
    for i, l in enumerate(ev):
        if pred(l):
            return i
    raise SystemExit("missing event")
pp = first(lambda l: l.startswith("pc00 run run --distribute force") and "sweep_map.py" in l)
stops = [max(i for i, l in enumerate(ev[:pp]) if l == pc + " pipedpeer stop") for pc in ("pc01", "pc02")]
up = max(i for i, l in enumerate(ev[:pp]) if l.startswith("cluster up 3") and "--systems pipedpeer" in l)
assert up > max(stops)
for sys_, f in (("ray", "sweep_ray.py"), ("dask", "sweep_dask.py")):
    run = first(lambda l: f in l)
    up = max(i for i, l in enumerate(ev[:run]) if l.startswith("cluster up 3") and ("--systems " + sys_) in l)
    down = max(i for i, l in enumerate(ev[:up]) if l == "cluster down")
PY
for pc in pc01 pc02; do
  [[ ! -e "$d/$pc/.local/share/pipedpeer/work/nar-cache" ]] || pnote "$pc closure cache not purged"
done
grep -qx 'cluster up 3' "$ev" || pnote "full cluster not brought back after COLD"
csv="$d/analysis-input/e24.csv"
for s in pipedpeer-force ray dask; do
  id="E24-zone-scale-lan-COLD-$s-n3-r1"
  j="$(csv_col "$csv" "$id" join_s)" w="$(csv_col "$csv" "$id" wall_s)"
  python3 -c "import sys; j, w = float(sys.argv[1]), float(sys.argv[2]); sys.exit(0 if j >= w > 0 else 1)" "$j" "$w" 2>/dev/null || pnote "$s join_s [$j] wall_s [$w]"
done
verdict "COLD: purge and fresh workers first, join_s >= wall_s"

# ---- Case 5: missing receipt / missing record
d="$(newdir)"
setup_lab "$d" 3
rm -f "$d/receipt.json"
out="$(cd "$REPO" && E24_N_PEERS=2 E24_NS=2 bash "$CAMP/e24.sh" --workloads WEAK --repeats 1 --warmup 0 2>&1)" || pnote "e24 exit $?: $(tail -5 <<<"$out")"
csv="$d/analysis-input/e24.csv"
for s in pipedpeer pipedpeer-force; do
  [[ "$(csv_col "$csv" "E24-zone-scale-lan-WEAK-$s-n3-r1" wall_s)" == NO-ROW ]] || pnote "$s row without a receipt"
  grep -q "E24-zone-scale-lan-WEAK-$s-n3-r1: no receipt" "$d/campaign.log" || pnote "$s: no receipt not logged"
done
[[ "$(csv_col "$csv" "E24-zone-scale-lan-WEAK-ray-n3-r1" wall_s)" != NO-ROW ]] || pnote "ray row missing"
(
  # shellcheck source=/dev/null
  source "$CAMP/e24.sh"
  e24_row scale 2 lan zone 0 WEAK dask 1 E24-NO-SUCH-RUN
) >"$d/out" 2>&1 || pnote "e24_row exit $?"
[[ "$(csv_col "$csv" E24-NO-SUCH-RUN wall_s)" == NO-ROW ]] || pnote "row for a run with no record"
grep -q 'E24-NO-SUCH-RUN: no record' "$d/campaign.log" || pnote "no record not logged"
verdict "missing receipt or record: no row, logged"

# ---- Case 6: --estimate over budget
d="$(newdir)"
setup_lab "$d" 3
out="$(cd "$REPO" && E24_NS="4 8 16 32" E24_CABLE_NS=16 E24_BUDGET_H=0.5 bash "$CAMP/e24.sh" --estimate 2>&1)" || pnote "estimate exit $?: $(tail -3 <<<"$out")"
c1="$(grep -n '^E24-CUT 1 cable at N=16' <<<"$out" | cut -d: -f1)"
c2="$(grep -n '^E24-CUT 2 N=4 repeats 3 -> 2' <<<"$out" | cut -d: -f1)"
[[ -n "$c1" && -n "$c2" && "$c1" -lt "$c2" ]] || pnote "cuts not in order: $(grep E24-CUT <<<"$out" | tr '\n' '|')"
first="$(grep '^E24-ESTIMATE ' <<<"$out" | head -1)"
last="$(grep '^E24-ESTIMATE ' <<<"$out" | tail -1)"
[[ "$first" != "$last" && "$last" == *after\ cuts* ]] || pnote "no new total: [$first] [$last]"
grep -q '^E24-OVER-BUDGET' <<<"$out" || pnote "0.5 h cannot hold the block: no OVER-BUDGET line"
out2="$(cd "$REPO" && E24_NS="4 8 16 32" E24_CABLE_NS=16 E24_BUDGET_H=1000 bash "$CAMP/e24.sh" --estimate 2>&1)" || pnote "estimate exit $?"
grep -q '^E24-CUT' <<<"$out2" && pnote "a cut within budget"
verdict "--estimate over budget: cable@16 first, then N=4 repeats, new total"

# ---- Case 7: WEAK majority checksum
d="$(newdir)"
export LAB_RESULTS="$d"
for r in "W1 pipedpeer 5.0" "W2 ray 5.0" "W3 dask 7.0"; do
  read -r id s ck <<<"$r"
  printf '{"run_id":"%s","workload":"WEAK","system":"%s","n":3,"wall_s":2.0,"result_ok":null,"exit_code":0,"git_commit":"abc","start_ns":1,"end_ns":2000000001,"result_lines":["SWEEP-OK items=10 seconds=1.0 checksum=%s"],"receipt":{"remote_items":3,"local_items":1}}\n' "$id" "$s" "$ck" >>"$d/runs.jsonl"
done
(
  # shellcheck source=/dev/null
  source "$CAMP/e24.sh"
  e24_row scale 2 lan zone 0 WEAK pipedpeer 1 W1
  e24_row scale 2 lan zone 0 WEAK ray 1 W2
  e24_row scale 2 lan zone 0 WEAK dask 1 W3
) >"$d/out" 2>&1 || pnote "e24_row exit $?: $(cat "$d/out")"
csv="$d/analysis-input/e24.csv"
[[ "$(csv_col "$csv" W1 result_ok)" == 1 ]] || pnote "W1 [$(csv_col "$csv" W1 result_ok)]"
[[ "$(csv_col "$csv" W2 result_ok)" == 1 ]] || pnote "W2 [$(csv_col "$csv" W2 result_ok)]"
[[ "$(csv_col "$csv" W3 result_ok)" == 0 ]] || pnote "W3 minority [$(csv_col "$csv" W3 result_ok)]"
verdict "WEAK: result_ok by majority checksum per N"

# ---- Case 8: set PCs not the first n of hosts.tsv
d="$(newdir)"
setup_lab "$d" 3
printf 'set\tpcs\tlayout\nscale\tpc00,pc02\tzone\n' >"$d/sets.tsv"
out="$(cd "$REPO" && E24_N_PEERS=1 E24_NS=1 bash "$CAMP/e24.sh" --workloads NOOP --repeats 1 --warmup 0 2>&1)" && pnote "exit 0 on a wrong host order"
grep -qE ' (run|python) ' "$d/events.log" && pnote "a run started"
grep -q 'not the first 2' "$d/BLOCKERS.md" 2>/dev/null || pnote "no blocker line: $(cat "$d/BLOCKERS.md" 2>/dev/null)"
verdict "set PCs not first in hosts.tsv: stop before any run, blocker named"

# ---- Case 9: Ctrl-C mid-profile
d="$(newdir)"
setup_lab "$d" 3
set -m
(
  cd "$REPO"
  export FAKE_RUN_SLEEP=6 E24_N_PEERS=2 E24_NS=2
  exec bash "$CAMP/e24.sh" --workloads NOOP --repeats 1 --warmup 0
) >"$d/out" 2>&1 &
pid=$!
set +m
for _ in $(seq 1 60); do
  grep -qE ' (run|python) ' "$d/events.log" && break
  sleep 0.5
done
kill -INT "$pid" 2>/dev/null || pnote "e24 already gone"
wait "$pid" 2>/dev/null || true
for pc in pc00 pc01 pc02; do grep -q "^$pc shape clear" "$d/events.log" || pnote "no clear on $pc"; done
grep -q '^cluster down' "$d/events.log" || pnote "no cluster down"
verdict "Ctrl-C mid-profile: shape clear on every PC, cluster down"

# ---- Case 10: WEAK cores from the usable-CPU probe, not hosts.tsv nproc
d="$(newdir)"
setup_lab "$d" 3
mkdir -p "$d/cg"
printf '0::/lab\n' >"$d/proc-cgroup"
awk -F'\t' 'BEGIN { OFS = "\t" } /^#/ { print; next } { print $1, $2, $3, "x", 16 }' "$d/hosts.tsv" >"$d/hosts.tsv.new" && mv "$d/hosts.tsv.new" "$d/hosts.tsv"
c1="$(
  export PP_NPROC=1 PP_CG_ROOT="$d/cg" PP_PROC_CGROUP="$d/proc-cgroup"
  # shellcheck source=/dev/null
  source "$CAMP/e24.sh"
  # shellcheck disable=SC2034  # read by e24_cores
  E24_PCS=(pc00 pc01 pc02)
  BENCH_PROCS=2 e24_cores 2>/dev/null
)"
[[ "$c1" == 4 ]] || pnote "probe 1 per peer + BENCH_PROCS 2: got [$c1], want 4 (not 2 + 16 x 2)"
c2="$(
  # shellcheck source=/dev/null
  source "$CAMP/e24.sh"
  # shellcheck disable=SC2317  # called by lab_usable_cpus
  lab_ssh() { return 255; }
  # shellcheck disable=SC2034  # read by e24_cores
  E24_PCS=(pc00 pc01 pc02)
  BENCH_PROCS=2 e24_cores 2>/dev/null
)"
[[ "$c2" == 34 ]] || pnote "probe unreadable: got [$c2], want hosts.tsv 16 x 2 + 2 = 34"
grep -q 'WEAK counts hosts.tsv nproc 16' "$d/campaign.log" || pnote "fallback to hosts.tsv not logged"
verdict "WEAK sizing: usable-CPU probe per peer first; hosts.tsv nproc only when the probe fails, logged"

# ---- Case 11: a row names the binary that ran (pp_version from the run record)
d="$(newdir)"
export LAB_RESULTS="$d"
printf '{"run_id":"V1","workload":"NOOP","system":"pipedpeer-force","n":3,"wall_s":2.0,"result_ok":true,"exit_code":0,"git_commit":"abc","pipedpeer_version":"dev-0cab59d","receipt":{"remote_items":3,"local_items":1}}\n' >"$d/runs.jsonl"
(
  # shellcheck source=/dev/null
  source "$CAMP/e24.sh"
  e24_row scale 2 lan zone 0 NOOP pipedpeer-force 1 V1
) >"$d/out" 2>&1 || pnote "e24_row exit $?: $(cat "$d/out")"
csv="$d/analysis-input/e24.csv"
[[ "$(csv_col "$csv" V1 pp_version)" == dev-0cab59d ]] || pnote "pp_version [$(csv_col "$csv" V1 pp_version)]"
[[ "$(head -1 "$csv")" == "$E24_HEADER" ]] || pnote "header [$(head -1 "$csv")]"
verdict "e24_row: pp_version from the record's pipedpeer_version (the binary that ran)"

echo "TOTAL: pass=$pass failed=$failed"
exit "$failed"
