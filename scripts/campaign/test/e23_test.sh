#!/usr/bin/env bash
# Case table for E23 (unit B2): the gate-accuracy sweep driver, on the fake lab.
#  1 --dry-run, sets uneven+even, 3 profiles -> every (set, profile, workload, system) run once, no ssh
#  2 profile change -> shape.sh apply on every PC of the set before the first run; SHAPE line per PC
#  3 Ctrl-C mid-profile -> shape.sh clear on every PC; cluster.sh down
#  4 receipt remote_items=12 -> row gate_choice=distributed, remote_items=12, plan fields
#  5 ray arm -> gate fields empty, not 0
#  6 run without a record -> no row; reason logged
#  7 rerun after a crash -> completed runs not repeated; a stale run dir is moved, not reused
#  8 --estimate with a 14 h grid -> the cuts in the fixed order and the new total
#  9 layout=regions -> layout=regions, emulated=1 off lan, 0 on unshaped lan
# 10 the Ray guard: exit 3 skips the point's Ray arm and logs RAY-STALL
# 11 floor ablation (ABL-1): 0.25x / 4x arms on uneven x lan/cable x the 5 floor points only,
#    their command sets PIPEDPEER_POOL_MIN_WORK and is not forced, rows carry gate fields,
#    --estimate prints their hours (<= 1.5 h); E23_ABLATION=0 removes them
# 12 FEAT-H dry run, layout zone: pipedpeer-first on uneven x every profile x the first-run
#    points; unsteady profile on uneven x its points x the 3 gate arms; busy on uneven x the
#    first profile x its points x 3 gate arms; none on even; feat hours printed, <= 2 h
# 13 layout regions, or E23_FEAT=0 -> no feat run, a NOTE says why
# 14 FEAT-H pass: before each pipedpeer-first run every PC's daemon stops, its decision
#    state (poolstats/probe/shared files) is removed and logged, it starts, cluster.sh ready
#    waits; no warm-up for the first arm; rows load idle/busy, busy run ids -busy-; the
#    hog runs on pc01 only during busy runs and is gone at the end; unsteady applied on
#    every PC, its rows emulated=1
# 15 decision-state reset fails on a PC -> that first run is skipped (logged), no row
# 16 Ctrl-C during a busy run -> the hog is stopped, shape cleared
# 17 --estimate over the feat budget -> E23-FEAT-CUT 1, 2, 3 in that order; never the unsteady profile
# 18 e23_row on a CSV written before the load column -> header extended, old rows kept, new row load=busy
# 20 e23_row -> pp_version = the run record's pipedpeer_version (the binary that ran); empty without one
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
  d="$(mktemp -d "$STATE/e-e23-test.XXXXXX")"
  echo "$d" >>"$DIRS_FILE"
  echo "$d"
}

# shellcheck source=/dev/null
source "$CAMP/test/fakelab.sh"

# setup_lab <dir> <n>: n fake PCs with pipedpeer/python/shape.sh stubs that
# log to <dir>/events.log, a sizes.env, sets.tsv (uneven = all n PCs) and
# profiles.tsv (lan, fibre).
setup_lab() {
  local dir="$1" n="$2" i pc v="$1/verif" pcs=""
  PATH="$ORIG_PATH"
  fakelab_init "$dir" "$n" || exit 90
  mkdir -p "$v"
  export HOME="$dir/home" LAB_RESULTS="$dir" LAB_RETRY_SLEEP=0.2 LAB_POLL_S=1
  export CLUSTER_SH="$v/cluster.sh" METRICS_SH="$v/metrics.sh" UPLOAD_SH="$v/upload.sh"
  export PATH="$v:$PATH"
  cat >"$v/pipedpeer" <<'EOF'
#!/usr/bin/env bash
[[ -n "${FAKELAB_DIR:-}" ]] || { echo "pipedpeer stub: no FAKELAB_DIR" >&2; exit 97; }
me="$(basename "$HOME")"
case "${1:-}" in
  run)
    printf '%s run %s\n' "$me" "$*" >>"$FAKELAB_DIR/events.log"
    if [[ -n "${FAKE_RUN_SLEEP:-}" ]]; then sleep "$FAKE_RUN_SLEEP" & wait $!; fi
    echo "SWEEP-OK items=10 seconds=1.0000 checksum=5.000000"
    jd="$HOME/.local/share/pipedpeer/jobs/$(date +%s%N)"; mkdir -p "$jd"
    if [[ -f "$FAKELAB_DIR/receipt.json" ]]; then cp "$FAKELAB_DIR/receipt.json" "$jd/receipt.json"; fi ;;
  jobs) echo '{"run_id":"x","steps":[]}' ;;
  status) echo "pipedpeer stub status" ;;
  stop|start)
    printf '%s %s\n' "$me" "$1" >>"$FAKELAB_DIR/events.log"
    [[ -e "$FAKELAB_DIR/fail-$1-$me" ]] && { echo "pipedpeer stub: $1 failed" >&2; exit 1; }
    true ;;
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
  # the hog's load generator: logs and sleeps (no real CPU load in a test)
  # shellcheck disable=SC2016  # expands in the stub
  printf '#!/usr/bin/env bash\nprintf "%%s stress-ng %%s\\n" "$(basename "$HOME")" "$*" >>"$FAKELAB_DIR/events.log"\nexec sleep 300\n' >"$v/stress-ng"
  chmod +x "$v/stress-ng"
  # the decision-state reset must only ever touch the fake PCs' data dirs
  unset XDG_DATA_HOME
  for ((i = 0; i < n; i++)); do
    pc="$(printf 'pc%02d' "$i")"
    pcs+="${pcs:+,}$pc"
    mkdir -p "$dir/$pc/pipedpeer-lab/runs" "$dir/$pc/pipedpeer-lab/venv/bin" "$dir/$pc/pipedpeer-lab/work/baselines"
    cp "$REPO/scripts/campaign/stamp.py" "$dir/$pc/pipedpeer-lab/work/stamp.py"
    cat >"$dir/$pc/pipedpeer-lab/venv/bin/python" <<'PY'
#!/usr/bin/env bash
printf '%s python %s\n' "$(basename "$HOME")" "$*" >>"$FAKELAB_DIR/events.log"
if [[ -n "${FAKE_RUN_SLEEP:-}" ]]; then sleep "$FAKE_RUN_SLEEP" & wait $!; fi
echo "SWEEP-OK items=10 seconds=1.0000 checksum=5.000000"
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
  printf 'BENCH_PROCS=4\nSWEEP_ITERS_PER_MS=10\nW2_ITEMS=50\nW3_TREES=100\n' >"$dir/sizes.env"
  printf 'set\tpcs\tlayout\nuneven\t%s\tzone\n' "$pcs" >"$dir/sets.tsv"
  printf 'profile\tdelay_ms\nlan\t0\nfibre\t0\n' >"$dir/profiles.tsv"
  : >"$dir/events.log"
  printf '{"remote_items":12,"local_items":4,"parts":[{"plan_pred_s":1.5,"plan_alone_s":3.0},{"plan_pred_s":0.5,"plan_alone_s":1.0}]}' >"$dir/receipt.json"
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

# ---- Case 1: dry run of the full grid
d="$(newdir)"
setup_lab "$d" 2
printf 'set\tpcs\tlayout\nuneven\tpc00,pc01\tzone\neven\tpc00,pc01\tzone\n' >"$d/sets.tsv"
printf 'profile\tdelay_ms\nlan\t0\nfibre\t0\ncable\t0\n' >"$d/profiles.tsv"
cat >"$d/verif/ssh" <<'EOF'
#!/usr/bin/env bash
echo "ssh reached in a dry run" >>"$FAKELAB_DIR/ssh-reached"
exit 255
EOF
chmod +x "$d/verif/ssh"
out="$(cd "$REPO" && E23_FEAT=0 E23_BUDGET_H=1000 bash "$CAMP/e23.sh" --dry-run 2>&1)" || pnote "dry exit $?: $(tail -3 <<<"$out")"
runs="$(grep -c '^RUN ' <<<"$out" || true)"
uniq_runs="$({ grep '^RUN ' <<<"$out" || true; } | sort -u | wc -l)"
[[ "$runs" == "$uniq_runs" ]] || pnote "duplicate RUN lines ($runs vs $uniq_runs unique)"
# 2 sets x 3 profiles x 18 workloads; arms: 5 (16 workloads), 3 (SVD x2),
# ray-pool on uneven x fibre x 9 GT points; the floor ablation (2 arms) on uneven x
# lan/cable x 5 points; every arm once per (set, profile, workload)
want=$((2 * 3 * (16 * 5 + 2 * 3) + 9 + 2 * 5 * 2))
[[ "$runs" == "$want" ]] || pnote "RUN lines $runs, want $want"
grep -q '^RUN uneven fibre GT5_2 ray-pool$' <<<"$out" || pnote "no ray-pool on uneven fibre GT5_2"
grep -q '^RUN even fibre GT5_2 ray-pool$' <<<"$out" && pnote "ray-pool on the even set"
grep -q '^RUN uneven lan SVD_S ray$' <<<"$out" && pnote "ray on a numpy point"
grep -q '^E23-ESTIMATE ' <<<"$out" || pnote "no estimate line"
[[ ! -e "$d/ssh-reached" ]] || pnote "ssh reached"
verdict "dry run: every (set, profile, workload, system) once, no ssh"

# ---- Case 2, 4, 5: a real (fake) pass over two profiles
d="$(newdir)"
setup_lab "$d" 2
out="$(cd "$REPO" && E23_FEAT=0 bash "$CAMP/e23.sh" --workloads GT5_2 --repeats 1 --warmup 0 2>&1)" || pnote "e23 exit $?: $(tail -5 <<<"$out")"
ev="$d/events.log"
for prof in lan fibre; do
  grep -q "^pc00 shape apply $prof" "$ev" || pnote "no apply $prof on pc00"
  grep -q "^pc01 shape apply $prof" "$ev" || pnote "no apply $prof on pc01"
  grep -q "^SHAPE-PC pc00 $prof SHAPE $prof" "$d/logs/e23-shape.log" 2>/dev/null || pnote "no SHAPE line pc00 $prof"
  grep -q "^SHAPE-PC pc01 $prof SHAPE $prof" "$d/logs/e23-shape.log" 2>/dev/null || pnote "no SHAPE line pc01 $prof"
done
# the first workload command of each profile comes after both applies of that profile
awk '/shape apply lan/ {a++} / (run|python) / && !seen {seen=1; if (a < 2) bad=1} END {exit bad}' "$ev" || pnote "a run before both lan applies"
awk '/shape apply fibre/ {f++; start=1} start && / (run|python) / {if (f < 2) bad=1; exit} END {exit bad}' "$ev" || pnote "a fibre run before both fibre applies"
verdict "profile change: shape apply on every PC first, SHAPE logged per PC"

csv="$d/analysis-input/e23.csv"
head -1 "$csv" | grep -qx 'set,profile,layout,workload,system,repeat,wall_s,result_ok,run_id,gate_choice,remote_items,local_items,plan_pred_s,plan_alone_s,emulated,git_commit,load,pp_version' || pnote "header: $(head -1 "$csv" 2>/dev/null)"
id="E23-zone-uneven-fibre-GT5_2-pipedpeer-n2-r1"
[[ "$(csv_col "$csv" "$id" gate_choice)" == distributed ]] || pnote "gate_choice [$(csv_col "$csv" "$id" gate_choice)]"
[[ "$(csv_col "$csv" "$id" remote_items)" == 12 ]] || pnote "remote_items [$(csv_col "$csv" "$id" remote_items)]"
[[ "$(csv_col "$csv" "$id" plan_pred_s)" == 2.0 ]] || pnote "plan_pred_s [$(csv_col "$csv" "$id" plan_pred_s)]"
[[ "$(csv_col "$csv" "$id" result_ok)" == 1 ]] || pnote "result_ok [$(csv_col "$csv" "$id" result_ok)]"
[[ "$(csv_col "$csv" "E23-zone-uneven-lan-GT5_2-pipedpeer-n2-r1" emulated)" == 0 ]] || pnote "lan zone emulated not 0"
[[ "$(csv_col "$csv" "$id" emulated)" == 1 ]] || pnote "fibre emulated not 1"
grep -q 'pc00 run run --distribute force' "$ev" || pnote "no forced run"
verdict "receipt remote_items=12 -> gate_choice=distributed, remote_items=12"

rid="E23-zone-uneven-lan-GT5_2-ray-n2-r1"
[[ "$(csv_col "$csv" "$rid" wall_s)" != NO-ROW ]] || pnote "no ray row"
for c in gate_choice remote_items local_items plan_pred_s plan_alone_s; do
  [[ "$(csv_col "$csv" "$rid" "$c")" == "" ]] || pnote "ray $c [$(csv_col "$csv" "$rid" "$c")]"
done
[[ "$(csv_col "$csv" "E23-zone-uneven-lan-GT5_2-plain-n1-r1" gate_choice)" == "" ]] || pnote "plain has a gate_choice"
verdict "ray arm: gate fields empty, not 0"

# ---- Case 3: Ctrl-C mid-profile
d="$(newdir)"
setup_lab "$d" 2
# Job control on: a background job of a script otherwise starts with SIGINT
# ignored, and bash cannot trap a signal ignored on entry.
set -m
(
  cd "$REPO"
  export FAKE_RUN_SLEEP=6
  exec bash "$CAMP/e23.sh" --workloads GT5_2 --repeats 1 --warmup 0
) >"$d/out" 2>&1 &
pid=$!
set +m
for _ in $(seq 1 60); do
  grep -qE ' (run|python) ' "$d/events.log" && break
  sleep 0.5
done
kill -INT "$pid" 2>/dev/null || pnote "e23 already gone"
wait "$pid" 2>/dev/null || true
grep -q '^pc00 shape clear' "$d/events.log" || pnote "no clear on pc00"
grep -q '^pc01 shape clear' "$d/events.log" || pnote "no clear on pc01"
grep -q '^cluster down' "$d/events.log" || pnote "no cluster down"
verdict "Ctrl-C mid-profile: shape clear on every PC, cluster down"

# ---- Case 6: e23_row on a run with no record
d="$(newdir)"
export LAB_RESULTS="$d"
: >"$d/runs.jsonl"
(
  # shellcheck source=/dev/null
  source "$CAMP/e23.sh"
  e23_row uneven lan zone 0 GT5_2 pipedpeer 1 E23-zone-uneven-lan-GT5_2-pipedpeer-n2-r1
) >"$d/out" 2>&1 || pnote "e23_row exit $?"
[[ "$(wc -l <"$d/analysis-input/e23.csv")" == 1 ]] || pnote "a row was written: $(cat "$d/analysis-input/e23.csv")"
grep -q 'E23-zone-uneven-lan-GT5_2-pipedpeer-n2-r1: no record' "$d/campaign.log" || pnote "reason not logged: $(cat "$d/campaign.log" 2>/dev/null)"
verdict "run without a record: no row, reason logged"

# ---- Case 7: rerun after a crash
d="$(newdir)"
setup_lab "$d" 2
printf 'profile\tdelay_ms\nlan\t0\n' >"$d/profiles.tsv"
done_id="E23-zone-uneven-lan-GT5_2-plain-n1-r1"
printf '{"run_id":"%s","experiment":"E23-zone-uneven-lan","workload":"GT5_2","system":"plain","wall_s":2.0,"result_ok":true,"exit_code":0,"git_commit":"abc"}\n' "$done_id" >"$d/runs.jsonl"
printf '{"run_id":"REF-GT5_2-plain-n1-r1","experiment":"REF","workload":"GT5_2","system":"plain","wall_s":2.0,"result_ok":null,"exit_code":0}\n' >>"$d/runs.jsonl"
mkdir -p "$d/reference"
echo "SWEEP-OK items=10 seconds=1.0000 checksum=5.000000" >"$d/reference/GT5_2-strong.txt"
stale="E23-zone-uneven-lan-GT5_2-pipedpeer-n2-r1"
mkdir -p "$d/pc00/pipedpeer-lab/runs/$stale"
echo 0 >"$d/pc00/pipedpeer-lab/runs/$stale/exit"
echo "OLD RUN" >"$d/pc00/pipedpeer-lab/runs/$stale/out"
out="$(cd "$REPO" && E23_FEAT=0 bash "$CAMP/e23.sh" --workloads GT5_2 --repeats 1 --warmup 0 2>&1)" || pnote "e23 exit $?: $(tail -5 <<<"$out")"
plain_runs="$(grep -c 'pc00 python sweep_map.py' "$d/events.log" || true)"
[[ "$plain_runs" == 0 ]] || pnote "the recorded plain run ran again ($plain_runs)"
ls -d "$d/pc00/pipedpeer-lab/runs/$stale".stale-* >/dev/null 2>&1 || pnote "stale dir not moved"
grep -q "ALREADY-STARTED" <<<"$out" && pnote "ALREADY-STARTED reuse"
python3 - "$d/runs.jsonl" "$stale" <<'PY' || pnote "stale run re-recorded from the old dir"
import json, sys
recs = [json.loads(l) for l in open(sys.argv[1]) if json.loads(l)["run_id"] == sys.argv[2]]
sys.exit(0 if len(recs) == 1 and recs[0]["result_lines"] and "OLD" not in json.dumps(recs[0]) else 1)
PY
[[ "$(grep -c "$done_id" "$d/analysis-input/e23.csv")" == 1 ]] || pnote "recorded run has no single row"
verdict "rerun after a crash: done runs skipped, stale dir moved"

# ---- Case 8: --estimate over budget
d="$(newdir)"
setup_lab "$d" 2
printf 'set\tpcs\tlayout\nuneven\tpc00,pc01\tzone\neven\tpc00,pc01\tzone\n' >"$d/sets.tsv"
printf 'profile\tdelay_ms\nlan\t0\nfibre\t0\ncable\t0\n' >"$d/profiles.tsv"
printf 'layout,set,profile,workload,plain_med,force_med,auto_med,ray_med,dask_med\nzone,uneven,lan,GT5_2,2,4,2.1,5,3\nzone,uneven,lan,GT50_10,10,10.2,10.1,10.3,10.1\n' >"$d/rehearsal.csv"
out="$(cd "$REPO" && E23_RUN_OVERHEAD_S=20 E23_BUDGET_H=1 bash "$CAMP/e23.sh" --estimate --rehearsal "$d/rehearsal.csv" 2>&1)" || pnote "estimate exit $?: $(tail -3 <<<"$out")"
c1="$(grep -n '^E23-CUT 1 repeats 5 -> 3' <<<"$out" | cut -d: -f1)"
c2="$(grep -n '^E23-CUT 2 even x fibre' <<<"$out" | cut -d: -f1)"
c3="$(grep -n '^E23-CUT 3 even x lan' <<<"$out" | cut -d: -f1)"
[[ -n "$c1" && -n "$c2" && -n "$c3" && "$c1" -lt "$c2" && "$c2" -lt "$c3" ]] || pnote "cuts not in order: $(grep E23-CUT <<<"$out" | tr '\n' '|')"
grep -q 'E23-CUT 1 .*GT5_2' <<<"$out" || pnote "cut 1 does not name GT5_2"
grep -q 'E23-CUT 1 .*GT50_10' <<<"$out" && pnote "cut 1 names GT50_10 (arms within 30%)"
grep -q 'uneven x' <<<"$(grep E23-CUT <<<"$out")" && pnote "an uneven cut"
first="$(grep '^E23-ESTIMATE ' <<<"$out" | head -1)"
last="$(grep '^E23-ESTIMATE ' <<<"$out" | tail -1)"
[[ "$first" != "$last" && "$last" == *after\ cuts* ]] || pnote "no new total: [$first] [$last]"
verdict "--estimate over budget: cuts in the fixed order, new total"

# ---- Case 9: layout=regions
d="$(newdir)"
export LAB_RESULTS="$d"
printf '{"run_id":"R1","wall_s":3.5,"result_ok":true,"exit_code":0,"git_commit":"abc1234","receipt":{"remote_items":0,"local_items":40}}\n' >"$d/runs.jsonl"
printf '{"run_id":"R2","wall_s":3.0,"result_ok":true,"exit_code":0,"git_commit":"abc1234","receipt":{"remote_items":0,"local_items":40}}\n' >>"$d/runs.jsonl"
(
  # shellcheck source=/dev/null
  source "$CAMP/e23.sh"
  e23_row uneven fibre regions 0 GT5_2 pipedpeer 1 R1
  e23_row uneven lan regions 0 GT5_2 pipedpeer 1 R2
) >"$d/out" 2>&1 || pnote "e23_row exit $?: $(cat "$d/out")"
csv="$d/analysis-input/e23.csv"
[[ "$(csv_col "$csv" R1 layout)" == regions ]] || pnote "layout [$(csv_col "$csv" R1 layout)]"
[[ "$(csv_col "$csv" R1 emulated)" == 1 ]] || pnote "fibre emulated [$(csv_col "$csv" R1 emulated)]"
[[ "$(csv_col "$csv" R2 emulated)" == 0 ]] || pnote "lan emulated [$(csv_col "$csv" R2 emulated)]"
[[ "$(csv_col "$csv" R1 gate_choice)" == local ]] || pnote "remote 0 -> local, got [$(csv_col "$csv" R1 gate_choice)]"
[[ "$(csv_col "$csv" R1 plan_pred_s)" == "" ]] || pnote "no plan -> empty"
verdict "layout=regions: layout kept, emulated off lan only"

# ---- Case 10: the Ray guard
d="$(newdir)"
setup_lab "$d" 2
printf 'profile\tdelay_ms\nlan\t0\n' >"$d/profiles.tsv"
cat >"$d/verif/guard" <<'EOF'
#!/usr/bin/env bash
printf 'guard %s\n' "$*" >>"$FAKELAB_DIR/events.log"
[[ "$1" == guard && "$3" == -- ]] || exit 64
exit 3
EOF
chmod +x "$d/verif/guard"
out="$(cd "$REPO" && E23_RAY_GUARD="$d/verif/guard" bash "$CAMP/e23.sh" --workloads GT5_2 --repeats 2 --warmup 0 2>&1)" || pnote "e23 exit $?: $(tail -5 <<<"$out")"
[[ "$(grep -c '^guard guard ' "$d/events.log")" == 1 ]] || pnote "guard calls: $(grep -c '^guard ' "$d/events.log") (want 1: skipped after exit 3)"
grep -q 'RAY-STALL' "$d/BLOCKERS.md" 2>/dev/null || pnote "no RAY-STALL in BLOCKERS.md"
grep -q 'python baselines/sweep_ray.py' "$d/events.log" && pnote "ray ran despite the guard"
grep -q 'python baselines/sweep_dask.py' "$d/events.log" || pnote "dask did not run"
verdict "Ray guard exit 3: Ray arm skipped for the point, RAY-STALL logged"

# ---- Case 11: the floor ablation
d="$(newdir)"
setup_lab "$d" 2
printf 'set\tpcs\tlayout\nuneven\tpc00,pc01\tzone\neven\tpc00,pc01\tzone\n' >"$d/sets.tsv"
printf 'profile\tdelay_ms\nlan\t0\nfibre\t0\ncable\t0\n' >"$d/profiles.tsv"
out="$(cd "$REPO" && E23_BUDGET_H=1000 bash "$CAMP/e23.sh" --dry-run 2>&1)" || pnote "dry exit $?"
abl="$(grep -E '^RUN .* pipedpeer-mw(025x|4x)$' <<<"$out" || true)"
[[ "$(wc -l <<<"$abl")" == 20 ]] || pnote "ablation RUN lines: $(wc -l <<<"$abl"), want 20"
grep -qE '^RUN uneven (lan|cable) (GT5_2|GT50_2|GT500_2|A821|GT50_10) ' <<<"$abl" || pnote "no ablation on the floor points"
grep -qvE '^RUN uneven (lan|cable) (GT5_2|GT50_2|GT500_2|A821|GT50_10) ' <<<"$abl" && pnote "ablation off the floor points: $(grep -vE '^RUN uneven (lan|cable) ' <<<"$abl" | head -2)"
est="$(grep '^E23-ABLATION ' <<<"$out" || true)"
python3 -c "import re, sys; h = float(re.search(r'[+]([0-9.]+) h', sys.argv[1]).group(1)); sys.exit(0 if 0 < h <= 1.5 else 1)" "$est" ||
  pnote "ablation hours not in (0, 1.5]: [$est]"
out0="$(cd "$REPO" && E23_ABLATION=0 E23_BUDGET_H=1000 bash "$CAMP/e23.sh" --dry-run 2>&1)" || pnote "dry exit $?"
grep -q 'pipedpeer-mw' <<<"$out0" && pnote "E23_ABLATION=0 still plans ablation arms"
(
  # shellcheck source=/dev/null
  source "$CAMP/systems.sh"
  export BENCH_PROCS=4 SWEEP_ITERS_PER_MS=10
  c4="$(sys_cmd pipedpeer-mw4x A821 2 RID)" cq="$(sys_cmd pipedpeer-mw025x A821 2 RID)"
  [[ "$c4" == *"-e PIPEDPEER_POOL_MIN_WORK=2 "* && "$cq" == *"-e PIPEDPEER_POOL_MIN_WORK=0.125 "* ]] || echo "floor env: [$c4] [$cq]"
  [[ "$c4$cq" == *"--distribute force"* ]] && echo "an ablation arm is forced"
  true
) >"$d/sysout" 2>&1
[[ ! -s "$d/sysout" ]] || pnote "$(cat "$d/sysout")"
export LAB_RESULTS="$d"
printf '{"run_id":"M4","wall_s":1.5,"result_ok":true,"exit_code":0,"git_commit":"abc1234","receipt":{"remote_items":0,"local_items":48}}\n' >>"$d/runs.jsonl"
(
  # shellcheck source=/dev/null
  source "$CAMP/e23.sh"
  e23_row uneven lan zone 0 A821 pipedpeer-mw4x 1 M4
) >"$d/out" 2>&1 || pnote "e23_row exit $?"
[[ "$(csv_col "$d/analysis-input/e23.csv" M4 gate_choice)" == local ]] || pnote "mw4x gate_choice [$(csv_col "$d/analysis-input/e23.csv" M4 gate_choice)]"
verdict "floor ablation: arms only where the floor binds, env set, gate fields, hours printed"

# ---- Case 12: FEAT-H dry run
d="$(newdir)"
setup_lab "$d" 2
printf 'set\tpcs\tlayout\nuneven\tpc00,pc01\tzone\neven\tpc00,pc01\tzone\n' >"$d/sets.tsv"
out="$(cd "$REPO" && E23_ABLATION=0 E23_BUDGET_H=1000 E23_FEAT_BUDGET_H=10 bash "$CAMP/e23.sh" --dry-run 2>&1)" || pnote "dry exit $?: $(tail -3 <<<"$out")"
dry="$out"
first="$(grep '^RUN .* pipedpeer-first' <<<"$out" || true)"
[[ "$(grep -c . <<<"$first")" == 10 ]] || pnote "pipedpeer-first RUN lines $(grep -c . <<<"$first"), want 10 (2 profiles x 5 points)"
grep -qvE '^RUN uneven (lan|fibre) (GT5_2|GT50_10|GT500_10|A821|W2S) pipedpeer-first$' <<<"$first" && pnote "first arm off its points: $(head -2 <<<"$first")"
uns="$(grep '^RUN uneven unsteady ' <<<"$out" || true)"
[[ "$(grep -c . <<<"$uns")" == 18 ]] || pnote "unsteady RUN lines $(grep -c . <<<"$uns"), want 18 (6 points x 3 arms)"
grep -qvE ' (plain|pipedpeer|pipedpeer-force)$' <<<"$uns" && pnote "unsteady has a non-gate arm"
busy="$(grep ' busy$' <<<"$out" || true)"
[[ "$(grep -c . <<<"$busy")" == 12 ]] || pnote "busy RUN lines $(grep -c . <<<"$busy"), want 12 (4 points x 3 arms)"
grep -qvE '^RUN uneven lan (GT50_10|GT500_10|A821|W2S) (plain|pipedpeer|pipedpeer-force) busy$' <<<"$busy" && pnote "busy off uneven x lan: $(head -2 <<<"$busy")"
grep -qE '^RUN even (unsteady|.* pipedpeer-first|.* busy$)' <<<"$out" && pnote "feat runs on the even set"
# GCP layout zone has the lan profile only: the default plan fits 2 h uncut
printf 'set\tpcs\tlayout\nuneven\tpc00,pc01\tzone\n' >"$d/sets.tsv"
printf 'profile\tdelay_ms\nlan\t0\n' >"$d/profiles.tsv"
out="$(cd "$REPO" && E23_BUDGET_H=1000 bash "$CAMP/e23.sh" --estimate 2>&1)" || pnote "estimate exit $?"
est="$(grep '^E23-FEAT-ESTIMATE ' <<<"$out" || true)"
python3 -c "import re, sys; m = re.search(r'hours=([0-9.]+)', sys.argv[1]); sys.exit(0 if m and 0 < float(m.group(1)) <= 2 else 1)" "$est" ||
  pnote "feat hours not in (0, 2]: [$est]"
grep -q '^E23-FEAT-CUT' <<<"$out" && pnote "a feat cut on the lan-only zone plan"
order="$(python3 -c '
import sys
ls = [l.split() for l in sys.stdin if l.startswith("RUN uneven ")]
def idx(f): return [i for i, l in enumerate(ls) if f(l)]
fl = idx(lambda l: l[2] == "lan" and l[4] == "pipedpeer-first")
wl = idx(lambda l: l[2] == "lan" and l[4] != "pipedpeer-first")
un = idx(lambda l: l[2] == "unsteady")
fa = idx(lambda l: l[4] == "pipedpeer-first")
if not (fl and wl and min(fl) > max(wl)): print("first-arm lan runs not after every other lan run (busy included)")
if not (un and fa and min(un) > max(fa)): print("unsteady not after the first-arm runs")
' <<<"$dry")"
[[ -z "$order" ]] || pnote "$order"
verdict "FEAT-H dry run: first arm, unsteady profile, busy condition on uneven only, hours printed"

# ---- Case 13: no feat off its layouts or with E23_FEAT=0
d="$(newdir)"
setup_lab "$d" 2
printf 'set\tpcs\tlayout\nuneven\tpc00,pc01\tregions\n' >"$d/sets.tsv"
out="$(cd "$REPO" && E23_BUDGET_H=1000 bash "$CAMP/e23.sh" --dry-run 2>&1)" || pnote "dry exit $?"
grep -qE 'pipedpeer-first|^RUN uneven unsteady| busy$' <<<"$out" && pnote "feat runs on layout regions"
grep -q '^E23-NOTE feat off' <<<"$out" || pnote "no NOTE for regions"
printf 'set\tpcs\tlayout\nuneven\tpc00,pc01\tzone\n' >"$d/sets.tsv"
out="$(cd "$REPO" && E23_FEAT=0 E23_BUDGET_H=1000 bash "$CAMP/e23.sh" --dry-run 2>&1)" || pnote "dry exit $?"
grep -qE 'pipedpeer-first|^RUN uneven unsteady| busy$' <<<"$out" && pnote "feat runs with E23_FEAT=0"
grep -q '^E23-NOTE feat off' <<<"$out" || pnote "no NOTE for E23_FEAT=0"
verdict "no feat runs on layout regions or with E23_FEAT=0; a NOTE says why"

# ---- Case 14: FEAT-H pass on the fake lab
d="$(newdir)"
setup_lab "$d" 2
printf 'profile\tdelay_ms\nlan\t0\n' >"$d/profiles.tsv"
for pc in pc00 pc01; do
  mkdir -p "$d/$pc/.local/share/pipedpeer"
  echo '{}' >"$d/$pc/.local/share/pipedpeer/poolstats.json"
  echo '{}' >"$d/$pc/.local/share/pipedpeer/poolprobe.json"
  echo keep >"$d/$pc/.local/share/pipedpeer/cluster.json"
done
out="$(cd "$REPO" && E23_ABLATION=0 bash "$CAMP/e23.sh" --workloads GT50_10 --repeats 1 --warmup 1 2>&1)" || pnote "e23 exit $?: $(tail -5 <<<"$out")"
ev="$d/events.log"
csv="$d/analysis-input/e23.csv"
python3 - "$ev" >"$d/order" 2>&1 <<'PY' || pnote "event order: $(cat "$d/order")"
import re, sys
ev = [l.rstrip("\n") for l in open(sys.argv[1])]
ready = [i for i, l in enumerate(ev) if l.startswith("cluster ready 2")]
if len(ready) != 1:
    sys.exit("cluster ready lines: %d, want 1 (one first-arm run, no warm-up)" % len(ready))
after = [i for i, l in enumerate(ev) if i > ready[0] and l.startswith("pc00 run")]
if not after:
    sys.exit("no pipedpeer run after the reset")
i = after[0]
before = ev[:i]
for pc in ("pc00", "pc01"):
    st = max((k for k, l in enumerate(before) if l == pc + " stop"), default=-1)
    sa = max((k for k, l in enumerate(before) if l == pc + " start"), default=-1)
    if not (0 <= st < sa):
        sys.exit("%s: no stop then start before the first-arm run" % pc)
rd = max((k for k, l in enumerate(before) if l.startswith("cluster ready 2")), default=-1)
if rd < max(k for k, l in enumerate(before) if l.endswith(" start")):
    sys.exit("no cluster ready after the restarts")
hs = [k for k, l in enumerate(ev) if l.startswith("pc01 stress-ng")]
if len(hs) != 1:
    sys.exit("hog starts on pc01: %d, want 1" % len(hs))
if any(l.startswith("pc00 stress-ng") for l in ev):
    sys.exit("hog on the submitter")
PY
python3 - "$d/runs.jsonl" <<'PY' || pnote "runs.jsonl: first-arm records wrong"
import json, sys
ids = [json.loads(l).get("run_id", "") for l in open(sys.argv[1]) if l.strip()]
f = [i for i in ids if "-pipedpeer-first-" in i]
sys.exit(0 if f == ["E23-zone-uneven-lan-GT50_10-pipedpeer-first-n2-r1"] else "first-arm ids %s" % f)
PY
for pc in pc00 pc01; do
  [[ -e "$d/$pc/.local/share/pipedpeer/poolstats.json" || -e "$d/$pc/.local/share/pipedpeer/poolprobe.json" ]] && pnote "$pc decision state not removed"
  [[ -e "$d/$pc/.local/share/pipedpeer/cluster.json" ]] || pnote "$pc cluster.json removed"
done
grep -q 'RESET .*pc01.*poolstats.json' "$d/campaign.log" || pnote "no reset log line naming the removed files"
[[ -z "$(ls "$d/pc01/pipedpeer-lab/hog/"*.pid 2>/dev/null)" ]] || pnote "hog pid file left"
hogpid="$({ grep -o 'HOG-START pc01 pid=[0-9]*' "$d/campaign.log" 2>/dev/null || true; } | head -1 | sed 's/.*pid=//')"
[[ -n "$hogpid" ]] || pnote "no HOG-START pc01 pid= log line"
[[ -n "$hogpid" ]] && kill -0 "$hogpid" 2>/dev/null && pnote "the hog (pid $hogpid) still runs"
[[ "$(csv_col "$csv" E23-zone-uneven-lan-GT50_10-pipedpeer-first-n2-r1 load)" == idle ]] || pnote "first-arm row load [$(csv_col "$csv" E23-zone-uneven-lan-GT50_10-pipedpeer-first-n2-r1 load)]"
[[ "$(csv_col "$csv" E23-zone-uneven-lan-busy-GT50_10-pipedpeer-n2-r1 load)" == busy ]] || pnote "busy row load [$(csv_col "$csv" E23-zone-uneven-lan-busy-GT50_10-pipedpeer-n2-r1 load)]"
[[ "$(csv_col "$csv" E23-zone-uneven-lan-busy-GT50_10-pipedpeer-n2-r1 profile)" == lan ]] || pnote "busy row profile"
[[ "$(csv_col "$csv" E23-zone-uneven-unsteady-GT50_10-pipedpeer-force-n2-r1 emulated)" == 1 ]] || pnote "unsteady row emulated [$(csv_col "$csv" E23-zone-uneven-unsteady-GT50_10-pipedpeer-force-n2-r1 emulated)]"
grep -q '^pc01 shape apply unsteady' "$ev" || pnote "no unsteady apply on pc01"
verdict "FEAT-H pass: reset before the first arm, hog only for busy runs, rows carry load, unsteady emulated"

# ---- Case 15: reset fails -> first run skipped
d="$(newdir)"
setup_lab "$d" 2
printf 'profile\tdelay_ms\nlan\t0\n' >"$d/profiles.tsv"
touch "$d/fail-start-pc01"
out="$(cd "$REPO" && E23_ABLATION=0 E23_UNSTEADY_POINTS='' E23_BUSY_POINTS='' bash "$CAMP/e23.sh" --workloads GT50_10 --repeats 1 --warmup 0 2>&1)" || pnote "e23 exit $?"
grep -q 'pipedpeer-first' "$d/events.log" && grep -q 'run .*pipedpeer-first' "$d/events.log" && pnote "first run ran after a failed reset"
[[ "$(csv_col "$d/analysis-input/e23.csv" E23-zone-uneven-lan-GT50_10-pipedpeer-first-n2-r1 load)" == NO-ROW ]] || pnote "a row for the skipped first run"
grep -q 'pipedpeer-first.*reset failed' "$d/campaign.log" || pnote "no reset-failed log line"
[[ "$(csv_col "$d/analysis-input/e23.csv" E23-zone-uneven-lan-GT50_10-pipedpeer-n2-r1 load)" == idle ]] || pnote "warm arm row missing"
verdict "decision-state reset fails: the first-arm run is skipped and logged, other arms run"

# ---- Case 16: Ctrl-C during a busy run stops the hog
d="$(newdir)"
setup_lab "$d" 2
printf 'profile\tdelay_ms\nlan\t0\n' >"$d/profiles.tsv"
set -m
(
  cd "$REPO"
  FAKE_RUN_SLEEP=6 E23_ABLATION=0 E23_FIRST_POINTS='' E23_UNSTEADY_POINTS='' exec bash "$CAMP/e23.sh" --workloads GT50_10 --repeats 1 --warmup 0
) >"$d/out" 2>&1 &
pid=$!
set +m
for _ in $(seq 1 200); do
  grep -q 'HOG-START' "$d/campaign.log" 2>/dev/null && break
  sleep 0.3
done
grep -q 'HOG-START' "$d/campaign.log" 2>/dev/null || pnote "no busy run started"
sleep 2
kill -INT "$pid" 2>/dev/null || pnote "e23 already gone"
wait "$pid" 2>/dev/null || true
hp="$(cat "$d/pc01/pipedpeer-lab/hog/hog.pid" 2>/dev/null || true)"
[[ -z "$hp" ]] || pnote "hog pid file still there ($hp)"
grep -q '^pc01 shape clear' "$d/events.log" || pnote "no shape clear"
grep -q 'HOG-STOP' "$d/campaign.log" || pnote "no HOG-STOP log line"
verdict "Ctrl-C during a busy run: hog stopped, shape cleared"

# ---- Case 17: feat estimate over its budget
d="$(newdir)"
setup_lab "$d" 2
printf 'profile\tdelay_ms\nlan\t0\nfibre\t0\n' >"$d/profiles.tsv"
out="$(cd "$REPO" && E23_FEAT_BUDGET_H=0.05 E23_BUDGET_H=1000 bash "$CAMP/e23.sh" --estimate 2>&1)" || pnote "estimate exit $?"
cuts="$(grep -o '^E23-FEAT-CUT [0-9]' <<<"$out" | awk '{print $2}' | paste -sd,)"
[[ "$cuts" == 1,2,3 ]] || pnote "feat cuts [$cuts], want 1,2,3"
grep -q '^E23-FEAT-OVER-BUDGET' <<<"$out" || pnote "no OVER-BUDGET line"
out2="$(cd "$REPO" && E23_FEAT_BUDGET_H=0.05 E23_BUDGET_H=1000 bash "$CAMP/e23.sh" --dry-run 2>&1)" || pnote "dry exit $?"
grep -q '^RUN uneven unsteady ' <<<"$out2" || pnote "unsteady profile cut"
grep -q ' busy$' <<<"$out2" && pnote "busy still planned after cut 3"
grep -q '^RUN uneven fibre .* pipedpeer-first$' <<<"$out2" && pnote "first arm on fibre after cut 1"
grep -q '^RUN uneven lan .* pipedpeer-first$' <<<"$out2" || pnote "first arm gone from lan"
verdict "feat estimate over budget: cuts 1, 2, 3 in order; unsteady and first-on-lan never cut"

# ---- Case 18: e23_row on an old CSV without the load column
d="$(newdir)"
export LAB_RESULTS="$d"
mkdir -p "$d/analysis-input"
printf 'set,profile,layout,workload,system,repeat,wall_s,result_ok,run_id,gate_choice,remote_items,local_items,plan_pred_s,plan_alone_s,emulated,git_commit\nuneven,lan,zone,A821,plain,1,2.0,1,OLD,,,,,,0,abc\n' >"$d/analysis-input/e23.csv"
printf '{"run_id":"NB","wall_s":1.5,"result_ok":true,"exit_code":0,"git_commit":"abc1234","receipt":{"remote_items":3,"local_items":45}}\n' >"$d/runs.jsonl"
(
  # shellcheck source=/dev/null
  source "$CAMP/e23.sh"
  e23_row uneven lan zone 0 A821 pipedpeer 1 NB busy
) >"$d/out" 2>&1 || pnote "e23_row exit $?: $(cat "$d/out")"
[[ "$(head -1 "$d/analysis-input/e23.csv")" == *,git_commit,load,pp_version ]] || pnote "header [$(head -1 "$d/analysis-input/e23.csv")]"
[[ "$(csv_col "$d/analysis-input/e23.csv" OLD wall_s)" == 2.0 ]] || pnote "old row lost"
[[ "$(csv_col "$d/analysis-input/e23.csv" NB load)" == busy ]] || pnote "new row load [$(csv_col "$d/analysis-input/e23.csv" NB load)]"
verdict "e23_row on a pre-load CSV: header extended, old rows kept, load written"

# ---- Case 19: the budget covers every set block of the campaign (coordinator 2026-12-09)
d="$(newdir)"
setup_lab "$d" 2
printf 'set\tpcs\tlayout\nuneven\tpc00,pc01\tzone\n' >"$d/sets.tsv"
printf 'profile\tdelay_ms\nlan\t0\n' >"$d/profiles.tsv"
{ printf 'layout\tset\tpcs\tprofile\tdelay_ms\n'
  printf 'zone\tuneven\tx\tlan\t0\nzone\teven\tx\tlan\t0\n'
  for s in uneven even; do for p in fibre cable; do printf 'regions\t%s\tx\t%s\t0\n' "$s" "$p"; done; done; } >"$d/e23-campaign.tsv"
{ echo "layout,set,profile,workload,plain_med,force_med"
  for w in GT5_2 GT5_10 GT5_60 GT50_2 GT50_10 GT50_60 GT500_2 GT500_10 GT500_60 GP1M_10 GP20M_10 W2 W2S W3 W3S SVD_S SVD_L A821; do echo "zone,uneven,lan,$w,1,2"; done; } >"$d/rehearsal.csv"
est() { (cd "$REPO" && E23_BUDGET_H="$1" bash "$CAMP/e23.sh" --estimate --rehearsal "$d/rehearsal.csv" 2>&1); }
tot() { sed -n 's/^E23-TOTAL-ESTIMATE hours=\([0-9.]*\).*/\1/p' <<<"$1"; }
uncut="$(tot "$(est 10000)")"
floor="$(tot "$(est 0.01)")"
cap="$(awk -v a="$uncut" -v b="$floor" 'BEGIN { printf "%.1f", (a + b) / 2 }')"
out="$(est "$cap")"
plan="$(cd "$REPO" && E23_BUDGET_H="$cap" bash "$CAMP/e23.sh" --dry-run --rehearsal "$d/rehearsal.csv" 2>&1)"
awk -v t="$(tot "$out")" -v c="$cap" 'BEGIN { exit !(t + 0 <= c + 0 && t + 0 > 0) }' || pnote "total $(tot "$out") over the cap $cap (uncut $uncut, floor $floor)"
grep -q 'E23-NOTE campaign .* 3 set blocks\|E23-NOTE campaign .* 4 set blocks' <<<"$out" || pnote "campaign not read: $(grep E23-NOTE <<<"$out" | head -2)"
grep -q '^E23-OVER-BUDGET' <<<"$out" && pnote "OVER-BUDGET under a reachable cap"
for b in "zone uneven lan" "regions uneven fibre" "regions uneven cable" "zone uneven unsteady"; do
	grep -q "^E23-BLOCK $b " <<<"$out" || pnote "block $b cut"
done
gp="$(sed -n 's/^E23-POINTS gate=\([0-9]*\).*/\1/p' <<<"$out")"
((gp >= 72)) || pnote "gate points $gp under 72"
grep -q 'pipedpeer-first' <<<"$plan" || pnote "first-run arm on lan cut from this block's plan"
grep -qE '(^|[^a-z])unsteady' <<<"$(grep -i 'unsteady' <<<"$plan")" || pnote "no unsteady entry in this block's plan"
grep -q 'regions' <<<"$(grep -E '^(RUN|PLAN)' <<<"$plan")" && pnote "another block's entries in this call's plan"
low="$(est 0.01)"
grep -q '^E23-OVER-BUDGET' <<<"$low" || pnote "unreachable cap: no OVER-BUDGET line"
gp2="$(sed -n 's/^E23-POINTS gate=\([0-9]*\).*/\1/p' <<<"$low")"
((gp2 >= 72)) || pnote "unreachable cap cut the gate points to $gp2"
grep -q "^E23-BLOCK zone uneven unsteady " <<<"$low" || pnote "unreachable cap cut the unsteady profile"
verdict "campaign budget: every set block over -> total within the cap after the fixed cuts; uneven, unsteady, first-run on lan and 72 gate points kept; an unreachable cap says OVER-BUDGET and keeps them"

# ---- Case 20: a row names the binary that ran (pp_version from the run record)
d="$(newdir)"
export LAB_RESULTS="$d"
printf '{"run_id":"V1","wall_s":3.5,"result_ok":true,"exit_code":0,"git_commit":"abc1234","pipedpeer_version":"dev-0cab59d","receipt":{"remote_items":0,"local_items":40}}\n' >"$d/runs.jsonl"
printf '{"run_id":"V2","wall_s":3.0,"result_ok":true,"exit_code":0,"git_commit":"abc1234","receipt":{"remote_items":0,"local_items":40}}\n' >>"$d/runs.jsonl"
(
  # shellcheck source=/dev/null
  source "$CAMP/e23.sh"
  e23_row uneven lan zone 0 GT5_2 pipedpeer 1 V1
  e23_row uneven lan zone 0 GT5_2 plain 1 V2
) >"$d/out" 2>&1 || pnote "e23_row exit $?: $(cat "$d/out")"
csv="$d/analysis-input/e23.csv"
[[ "$(csv_col "$csv" V1 pp_version)" == dev-0cab59d ]] || pnote "V1 pp_version [$(csv_col "$csv" V1 pp_version)]"
[[ "$(csv_col "$csv" V2 pp_version)" == "" ]] || pnote "V2 without a version: [$(csv_col "$csv" V2 pp_version)], want empty"
[[ "$(csv_col "$csv" V1 git_commit)" == abc1234 ]] || pnote "git_commit [$(csv_col "$csv" V1 git_commit)]"
verdict "e23_row: pp_version from the record's pipedpeer_version (the binary that ran), empty when the record has none"

echo "TOTAL: pass=$pass failed=$failed"
exit "$failed"
