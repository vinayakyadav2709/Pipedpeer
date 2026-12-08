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
out="$(cd "$REPO" && E23_BUDGET_H=1000 bash "$CAMP/e23.sh" --dry-run 2>&1)" || pnote "dry exit $?: $(tail -3 <<<"$out")"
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
out="$(cd "$REPO" && bash "$CAMP/e23.sh" --workloads GT5_2 --repeats 1 --warmup 0 2>&1)" || pnote "e23 exit $?: $(tail -5 <<<"$out")"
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
head -1 "$csv" | grep -qx 'set,profile,layout,workload,system,repeat,wall_s,result_ok,run_id,gate_choice,remote_items,local_items,plan_pred_s,plan_alone_s,emulated,git_commit' || pnote "header: $(head -1 "$csv" 2>/dev/null)"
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
out="$(cd "$REPO" && bash "$CAMP/e23.sh" --workloads GT5_2 --repeats 1 --warmup 0 2>&1)" || pnote "e23 exit $?: $(tail -5 <<<"$out")"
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
c1="$(grep -n '^E23-CUT 1 even x fibre' <<<"$out" | cut -d: -f1)"
c2="$(grep -n '^E23-CUT 2 even x lan' <<<"$out" | cut -d: -f1)"
c3="$(grep -n '^E23-CUT 3 repeats 5 -> 3' <<<"$out" | cut -d: -f1)"
[[ -n "$c1" && -n "$c2" && -n "$c3" && "$c1" -lt "$c2" && "$c2" -lt "$c3" ]] || pnote "cuts not in order: $(grep E23-CUT <<<"$out" | tr '\n' '|')"
grep -q 'E23-CUT 3 .*GT5_2' <<<"$out" || pnote "cut 3 does not name GT5_2"
grep -q 'E23-CUT 3 .*GT50_10' <<<"$out" && pnote "cut 3 names GT50_10 (arms within 30%)"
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

echo "TOTAL: pass=$pass failed=$failed"
exit "$failed"
