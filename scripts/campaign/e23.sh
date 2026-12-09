#!/usr/bin/env bash
# e23.sh: E23, the gate-accuracy sweep. For every machine set (sets.tsv) and
# link profile (profiles.tsv) it shapes every PC of the set, then runs each
# workload point on its arms: plain (the submitter alone), pipedpeer (the
# gate decides), pipedpeer-force (always spread), ray, dask, and ray-pool on
# the uneven set x fibre x GT points; numpy points run the first three only.
#
#   e23.sh [--dry-run] [--estimate] [--workloads a,b] [--repeats k]
#          [--warmup k] [--rehearsal points.csv] [-h]
#   e23.sh --one <exp> <w> <system> <n> <repeat> <warmup 0|1> <timeout_s>
#
# Inputs, under $LAB:
#   sets.tsv      set<TAB>pcs<TAB>layout; pcs a comma list of hosts.tsv ids,
#                 submitter first, and they must be the first PCs of
#                 hosts.tsv (cluster.sh and run.sh take the first n).
#   profiles.tsv  profile<TAB>delay_ms; absent: lan, fibre, cable at delay 0.
#   sizes.env     from calibrate.sh (BENCH_PROCS sizes the GT points).
# Each profile is applied on every PC of the set with
#   sudo bash ~/pipedpeer-lab/shape.sh apply <profile> --delay-ms <n>
# and each PC's "shape.sh show" line is logged to logs/e23-shape.log as
# "SHAPE-PC <pc> <profile> <line>". Every exit path, Ctrl-C included, runs
# shape.sh clear on the set's PCs, stops metrics and runs cluster.sh down.
#
# Output: analysis-input/e23.csv, one row per measured run (warm-ups have
# none), columns E23_COLS (contract in the gate step file). The raw run stays
# beside it: runs.jsonl holds the record (receipt included, start/end in UTC
# ns) and hosts/<submitter>/runs/<run_id>/ the run's out, err, receipt.json
# and timeline.json; run_id links a row to both. Host metrics are sampled per
# (set, profile) by metrics.sh. A run that left no record gets no row and a
# log line.
#
# Run ids: E23-<layout>-<set>-<profile>-<w>-<system>-n<n>-r<k>. A run id
# already in runs.jsonl is skipped, so a crashed pass resumes; a run dir left
# on the PC by a run that never got recorded is moved aside first (a new run
# under the old id would otherwise re-record the old one: ALREADY-STARTED).
#
# Ray guard: with E23_RAY_GUARD set, each ray/ray-pool run is started as
#   "$E23_RAY_GUARD" guard <point-id> -- e23.sh --one ...
# and an exit of 3 skips that system for the rest of the point (RAY-STALL in
# BLOCKERS.md).
#
# Floor ablation (ABL-1, E23_ABLATION=0 turns it off): on the uneven set x
# E23_ABL_PROFILES (lan cable) x GT5_2, GT50_2, GT500_2, A821, GT50_10 two
# more arms run the gate with PIPEDPEER_POOL_MIN_WORK at 0.25x and 4x its
# default (pipedpeer-mw025x, pipedpeer-mw4x); --estimate prints their hours.
#
# Decision conditions (FEAT-H; E23_FEAT=0 turns them off), on the set
# E23_FEAT_SET (uneven) of the layouts in E23_FEAT_LAYOUTS ("zone local"):
#   first-run  arm pipedpeer-first on E23_FIRST_POINTS x every profile: before
#              each of its runs every PC of the set stops its daemon, loses its
#              decision state (E23_FIRST_RESET_GLOBS in its pipedpeer data dir:
#              pool statistics, probe cache, shared history; logged per PC),
#              starts again, and "cluster.sh ready" waits for the set; a run
#              whose reset failed is skipped and logged. No warm-up run. These
#              runs come after the profile's other points (busy included), so
#              a reset never cools the warm arm of a point still to run.
#   unsteady   profile unsteady (shape.sh: rate and delay cycle, emulated) on
#              E23_UNSTEADY_POINTS x plain, pipedpeer, pipedpeer-force.
#   busy       hog.sh on the set's PC number E23_BUSY_PC_INDEX (1, the first
#              peer) busies half its usable CPUs during the runs of
#              E23_BUSY_POINTS x the first profile x the three gate arms; run
#              ids carry -busy after the profile, rows load=busy (else idle).
# Their hours (budget E23_FEAT_BUDGET_H, 2) print as E23-FEAT-ESTIMATE; over
# it, or over the whole cap below, they are cut in this order, each logged as
# E23-FEAT-CUT: the first-run arm kept on the first profile (lan) only,
# repeats 5 -> 3 on unsteady and busy points, the busy condition dropped. The
# unsteady profile is never cut.
#
# Budget: one cap, E23_BUDGET_H (10), over the whole campaign: every set block
# in $LAB/e23-campaign.tsv (E23_CAMPAIGN; layout, set, pcs, profile, delay_ms,
# written by run-paper.sh before its first block), else sets.tsv x
# profiles.tsv. Each call computes the same plan for all blocks and runs only
# its own (sets.tsv). --estimate prints the run count and hours (local time of
# a point, from its id or sizes.env, plus E23_RUN_OVERHEAD_S per run). Over
# the cap it cuts, in this order and logging each: repeats 5 -> 3 for points
# whose arms differ by more than 30% in the rehearsal (--rehearsal,
# analyse_gate.py's e23-points.csv), the even set x fibre, the even set x lan
# (each skipped if it would leave fewer than E23_MIN_POINTS, 72, gate points),
# the floor ablation, then the feat cuts above. Never cut: the uneven set, the
# unsteady profile, the first-run arm on lan, the last 3 repeats of a point.
# E23-BLOCK lines give points, runs, hours and repeats per block and profile;
# E23-OVER-BUDGET says when the cap cannot be met. The run uses the same plan.
# shellcheck disable=SC2153  # CLUSTER_SH, METRICS_SH, UPLOAD_SH come from run.sh
set -euo pipefail
E23_D="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=/dev/null
. "$E23_D/lib.sh"
# shellcheck source=/dev/null
. "$E23_D/run.sh"
E23_COLS="set,profile,layout,workload,system,repeat,wall_s,result_ok,run_id,gate_choice,remote_items,local_items,plan_pred_s,plan_alone_s,emulated,git_commit,load,pp_version"
E23_WORKLOADS="GT5_2,GT5_10,GT5_60,GT50_2,GT50_10,GT50_60,GT500_2,GT500_10,GT500_60,GP1M_10,GP20M_10,W2,W2S,W3,W3S,SVD_S,SVD_L,A821"

e23_usage() {
	cat <<'USAGE'
usage: e23.sh [--dry-run] [--estimate] [--workloads a,b] [--repeats k]
              [--warmup k] [--rehearsal points.csv] [-h]
Runs E23 over $LAB/sets.tsv x $LAB/profiles.tsv; see the header of this file.
USAGE
}

# e23_plan: the plan as "PLAN<TAB>set<TAB>pcs<TAB>layout<TAB>profile<TAB>delay
# <TAB>workload<TAB>repeats<TAB>arms<TAB>timeout_s<TAB>load" lines (load idle|busy), after the budget
# cuts, and the E23-ESTIMATE / E23-CUT / E23-NOTE lines that explain it.
e23_plan() {
	E23P_SETS="$LAB/sets.tsv" E23P_PROFILES="$LAB/profiles.tsv" E23P_SIZES="$LAB/sizes.env" \
		E23P_WORKLOADS="$E23_WL" E23P_REPEATS="$E23_REPEATS" E23P_WARMUP="$E23_WARMUP" \
		E23P_REHEARSAL="$E23_REHEARSAL" E23P_CAMPAIGN="${E23_CAMPAIGN:-$LAB/e23-campaign.tsv}" python3 - <<'PY'
import csv, math, os, re, sys

env = os.environ


def note(s):
    print(s)


def read_tsv(path, cols):
    rows = []
    with open(path) as fh:
        rd = csv.DictReader((l for l in fh if l.strip() and not l.startswith("#")), delimiter="\t")
        for c in cols:
            if c not in (rd.fieldnames or []):
                sys.exit("E23-ERROR %s has no column %s" % (path, c))
        for r in rd:
            rows.append({c: r[c].strip() for c in cols})
    return rows


sets = read_tsv(env["E23P_SETS"], ["set", "pcs", "layout"])
if os.path.exists(env["E23P_PROFILES"]):
    profiles = read_tsv(env["E23P_PROFILES"], ["profile", "delay_ms"])
else:
    note("E23-NOTE no profiles.tsv: lan, fibre, cable at delay 0")
    profiles = [{"profile": p, "delay_ms": "0"} for p in ("lan", "fibre", "cable")]

sizes = {}
target = None
if os.path.exists(env["E23P_SIZES"]):
    for l in open(env["E23P_SIZES"]):
        m = re.match(r"^([A-Z0-9_]+)=(\S+)", l)
        if m:
            sizes[m.group(1)] = m.group(2)
        m = re.search(r"target (\d+)s", l)
        if m and target is None:
            target = float(m.group(1))
else:
    note("E23-NOTE no sizes.env: estimates use BENCH_PROCS=1 and a 120 s W2/W3")
procs = int(sizes.get("BENCH_PROCS", "1") or 1)
target = target or 120.0


def local_s(w):
    m = re.match(r"^G[TP][^_]*_(\d+)$", w)
    if m:
        return float(m.group(1))
    if w == "A821":
        return math.ceil(48 / procs) * 0.048
    if w in ("W2", "W3"):
        return target
    if w in ("W2S", "W3S"):
        return target / 5
    if w == "SVD_S":
        return float(env.get("E23_SVD_S_LOCAL_S", "5"))
    if w == "SVD_L":
        return float(env.get("E23_SVD_L_LOCAL_S", "40"))
    sys.exit("E23-ERROR unknown workload %s" % w)


ABL = env.get("E23_ABLATION", "1") != "0"
ABL_PROFILES = env.get("E23_ABL_PROFILES", "lan cable").split()
ABL_POINTS = ("GT5_2", "GT50_2", "GT500_2", "A821", "GT50_10")
ABL_ARMS = ["pipedpeer-mw025x", "pipedpeer-mw4x"]


def arms(w, s, p):
    if w.startswith("SVD"):
        return ["plain", "pipedpeer", "pipedpeer-force"]
    a = ["plain", "pipedpeer", "pipedpeer-force", "ray", "dask"]
    if s == "uneven" and p == "fibre" and re.match(r"^GT\d+_\d+$", w):
        a.append("ray-pool")
    # ABL-1: the dispatch floor at 0.25x and 4x, where it can bind
    if ABL and s == "uneven" and p in ABL_PROFILES and w in ABL_POINTS:
        a += ABL_ARMS
    return a


workloads = [w for w in env["E23P_WORKLOADS"].split(",") if w]
base = env["E23P_REPEATS"]
warm = int(env["E23P_WARMUP"])
overhead = float(env.get("E23_RUN_OVERHEAD_S", "15"))
budget = float(env.get("E23_BUDGET_H", "10"))
min_points = int(env.get("E23_MIN_POINTS", "72"))

# Set blocks. With a campaign file (E23P_CAMPAIGN: layout, set, pcs, profile,
# delay_ms; one row per set block and profile, written by run-paper.sh before
# the first block) the plan and its budget cover every block of the campaign,
# and this call runs only its own block (the set of sets.tsv); without one,
# the blocks are sets.tsv x profiles.tsv. Every call computes the same plan.
blocks = []
camp = env.get("E23P_CAMPAIGN", "")
if camp and os.path.exists(camp):
    for r in read_tsv(camp, ["layout", "set", "pcs", "profile", "delay_ms"]):
        b = next((b for b in blocks if b["layout"] == r["layout"] and b["set"] == r["set"]), None)
        if b is None:
            b = dict(set=r["set"], pcs=r["pcs"], layout=r["layout"], profiles=[])
            blocks.append(b)
        if r["profile"] not in [p["profile"] for p in b["profiles"]]:
            b["profiles"].append({"profile": r["profile"], "delay_ms": r["delay_ms"]})
    for s in sets:
        b = next((b for b in blocks if b["layout"] == s["layout"] and b["set"] == s["set"]), None)
        if b is None:
            sys.exit("E23-ERROR set %s (layout %s) of sets.tsv is not in the campaign file %s" % (s["set"], s["layout"], camp))
        b["pcs"] = s["pcs"]
    note("E23-NOTE campaign %s: %d set blocks; the budget covers all of them" % (camp, len(blocks)))
else:
    blocks = [dict(set=s["set"], pcs=s["pcs"], layout=s["layout"], profiles=list(profiles)) for s in sets]
current = {(s["layout"], s["set"]) for s in sets}

plan = []
for b in blocks:
    for p in b["profiles"]:
        for w in workloads:
            reps = int(base) if base else (10 if w in ("A821", "GT50_10") else 5)
            plan.append(dict(set=b["set"], pcs=b["pcs"], layout=b["layout"], profile=p["profile"],
                             delay=p["delay_ms"], w=w, reps=reps, arms=arms(w, b["set"], p["profile"]),
                             load="idle", feat=""))

# FEAT-H: first-run arm, unsteady profile, busy peer (see the file header)
FEAT = env.get("E23_FEAT", "1") != "0"
FEAT_LAYOUTS = env.get("E23_FEAT_LAYOUTS", "zone local").split()
FEAT_SET = env.get("E23_FEAT_SET", "uneven")
GATE3 = ["plain", "pipedpeer", "pipedpeer-force"]
reset_s = float(env.get("E23_FIRST_RESET_S", "20"))
fbudget = float(env.get("E23_FEAT_BUDGET_H", "2"))


def points(name, default):
    return [w for w in env.get(name, default).split(",") if w and w in workloads]


FIRST = points("E23_FIRST_POINTS", "GT5_2,GT50_10,GT500_10,A821,W2S")
UNST = points("E23_UNSTEADY_POINTS", "GT5_2,GT50_10,GT500_10,GP20M_10,A821,W2S")
BUSY = points("E23_BUSY_POINTS", "GT50_10,GT500_10,A821,W2S")


def cost_of(x):
    """(runs, seconds) of one plan entry: first-run entries have no warm-up
    and a reset of E23_FIRST_RESET_S each; the rest every arm plus warm-up."""
    if x["feat"] == "first":
        return x["reps"], x["reps"] * (local_s(x["w"]) + overhead + reset_s)
    n = len(x["arms"]) * (x["reps"] + warm)
    return n, n * (local_s(x["w"]) + overhead)


def cost(pl, feat=None):
    sel = [x for x in pl if feat is None or (x["feat"] != "") == feat]
    return sum(cost_of(x)[0] for x in sel), sum(cost_of(x)[1] for x in sel) / 3600


def feat_hours(pl):
    hs = {k: sum(cost_of(x)[1] for x in pl if x["feat"] == k) / 3600 for k in ("first", "unsteady", "busy")}
    return cost(pl, True)[0], sum(hs.values()), hs["first"], hs["unsteady"], hs["busy"]


def total(pl):
    return cost(pl)[1]


def gate_points(pl):
    """Gate-accuracy points (layout, set, profile, workload) with the three gate arms."""
    return len({(x["layout"], x["set"], x["profile"], x["w"]) for x in pl
                if x["feat"] == "" and all(a in x["arms"] for a in GATE3) and x["reps"] >= 3})


def first_profile(b):
    names = [p["profile"] for p in b["profiles"]]
    return "lan" if "lan" in names else (names[0] if names else "")


feat_blocks = []
if not FEAT:
    note("E23-NOTE feat off: E23_FEAT=0")
else:
    for b in blocks:
        if b["set"] != FEAT_SET:
            continue
        if b["layout"] not in FEAT_LAYOUTS:
            note("E23-NOTE feat off: layout %s not in E23_FEAT_LAYOUTS (%s)" % (b["layout"], " ".join(FEAT_LAYOUTS)))
            continue
        feat_blocks.append(b)
    if not any(b["set"] == FEAT_SET for b in blocks):
        note("E23-NOTE feat off: no set %s in sets.tsv" % FEAT_SET)
for b in feat_blocks:
    fp = first_profile(b)
    fdelay = next(p["delay_ms"] for p in b["profiles"] if p["profile"] == fp)
    mine = lambda x: x["layout"] == b["layout"] and x["set"] == b["set"]
    profs = [p["profile"] for p in b["profiles"]]
    firsts = {p: [dict(x, arms=["pipedpeer-first"], load="idle", feat="first") for x in plan
                  if mine(x) and x["profile"] == p and x["feat"] == "" and x["w"] in FIRST] for p in profs}
    busy = [dict(set=b["set"], pcs=b["pcs"], layout=b["layout"], profile=fp, delay=fdelay, w=w,
                 reps=int(base) if base else 5, arms=list(GATE3), load="busy", feat="busy") for w in BUSY]
    unst = [dict(set=b["set"], pcs=b["pcs"], layout=b["layout"], profile="unsteady",
                 delay=env.get("E23_UNSTEADY_DELAY_MS", "0"), w=w, reps=int(base) if base else 5, arms=list(GATE3),
                 load="idle", feat="unsteady") for w in UNST]
    # Per profile: its idle points, then (first profile) the busy points, then
    # the first-run arm's runs, so a reset never cools the warm arm of a point
    # still to come under that profile; the unsteady profile after the last.
    at = [i for i, x in enumerate(plan) if mine(x) and x["profile"] == fp]
    if not at:
        at = [i for i, x in enumerate(plan) if mine(x)] or [len(plan) - 1]
    plan[at[-1] + 1:at[-1] + 1] = busy
    for p in profs:
        at = [i for i, x in enumerate(plan) if mine(x) and x["profile"] == p]
        plan[at[-1] + 1:at[-1] + 1] = firsts[p]
    at = [i for i, x in enumerate(plan) if mine(x)] or [len(plan) - 1]
    plan[at[-1] + 1:at[-1] + 1] = unst

runs, hours = cost(plan, False)
note("E23-ESTIMATE runs=%d hours=%.1f (budget %.1f h for the whole campaign incl. feat, %.0f s overhead per run)"
     % (runs, hours, budget, overhead))


def abl_cost(pl):
    secs = sum(sum(1 for a in x["arms"] if a in ABL_ARMS) * (x["reps"] + warm) * (local_s(x["w"]) + overhead)
               for x in pl)
    return secs / 3600


if ABL:
    note("E23-ABLATION floor 0.25x and 4x on uneven x %s x %s: +%.1f h of the estimate"
         % ("/".join(ABL_PROFILES), ",".join(ABL_POINTS), abl_cost(plan)))

# The cap holds for base + ablation + feat over every block. Cuts in a fixed
# order, each logged, only while over: (1) repeats 5 -> 3 on points whose arms
# differ by > 30% in the rehearsal (their decision is clear with fewer), (2)
# even x fibre, (3) even x lan, each skipped when it would leave fewer than
# E23_MIN_POINTS (72) gate points, the power floor of the gate step, (4) the
# floor ablation, then the feat cuts below. Never cut: the uneven set, the
# unsteady profile, the first-run arm on lan, any point's last 3 repeats.
cut = False
if total(plan) > budget:
    reh = env.get("E23P_REHEARSAL", "")
    if not reh or not os.path.exists(reh):
        note("E23-CUT 1 skipped: no rehearsal points file (--rehearsal)")
    else:
        spread = {}
        with open(reh) as fh:
            for r in csv.DictReader(fh):
                meds = [float(v) for k, v in r.items()
                        if k.endswith("_med") and not k.startswith("first") and v not in ("", None)]
                if len(meds) >= 2 and min(meds) > 0:
                    spread[r["workload"]] = max(spread.get(r["workload"], 0), max(meds) / min(meds))
        wide = sorted(w for w, v in spread.items() if v > 1.3)
        hit = [w for w in wide if any(x["w"] == w and x["reps"] > 3 and x["feat"] == "" for x in plan)]
        for x in plan:
            if x["w"] in hit and x["reps"] > 3 and x["feat"] == "":
                x["reps"] = 3
        runs, hours = cost(plan, False)
        cut = cut or bool(hit)
        note("E23-CUT 1 repeats 5 -> 3 for %s (arms differ by > 30%% in the rehearsal): runs=%d hours=%.1f"
             % (",".join(hit) or "no point", runs, hours))
for i, (sname, pname) in enumerate((("even", "fibre"), ("even", "lan")), start=2):
    if total(plan) <= budget:
        break
    drop = [x for x in plan if x["set"] == sname and x["profile"] == pname]
    if not drop:
        note("E23-CUT %d %s x %s: not in the plan, nothing to cut" % (i, sname, pname))
        continue
    left = [x for x in plan if x not in drop]
    if gate_points(left) < min_points:
        note("E23-CUT %d %s x %s skipped: would leave %d gate points, under the %d the accuracy bound needs"
             % (i, sname, pname, gate_points(left), min_points))
        continue
    plan = left
    runs, hours = cost(plan, False)
    cut = True
    note("E23-CUT %d %s x %s dropped: runs=%d hours=%.1f" % (i, sname, pname, runs, hours))
if total(plan) > budget and ABL and abl_cost(plan) > 0:
    for x in plan:
        x["arms"] = [a for a in x["arms"] if a not in ABL_ARMS]
    runs, hours = cost(plan, False)
    cut = True
    note("E23-CUT 4 the floor ablation dropped: runs=%d hours=%.1f" % (runs, hours))
if cut:
    note("E23-ESTIMATE runs=%d hours=%.1f after cuts" % (runs, hours))

if feat_blocks:
    fr, fh, f1, f2, f3 = feat_hours(plan)
    note("E23-FEAT-ESTIMATE runs=%d hours=%.2f (budget %.1f h): first-run %.2f h, unsteady %.2f h, busy %.2f h"
         % (fr, fh, fbudget, f1, f2, f3))
    fcut = False
    keep_first = {(b["layout"], b["set"]): first_profile(b) for b in feat_blocks}
    over = lambda: fh > fbudget or total(plan) > budget
    if over():
        plan = [x for x in plan if not (x["feat"] == "first" and x["profile"] != keep_first[(x["layout"], x["set"])])]
        fr, fh, *_ = feat_hours(plan)
        fcut = True
        note("E23-FEAT-CUT 1 first-run arm on %s only: runs=%d hours=%.2f"
             % ("/".join(sorted(set(keep_first.values()))), fr, fh))
    if over():
        for x in plan:
            if x["feat"] in ("unsteady", "busy") and x["reps"] > 3:
                x["reps"] = 3
        fr, fh, *_ = feat_hours(plan)
        note("E23-FEAT-CUT 2 repeats 5 -> 3 on unsteady and busy points: runs=%d hours=%.2f" % (fr, fh))
    if over():
        plan = [x for x in plan if x["feat"] != "busy"]
        fr, fh, *_ = feat_hours(plan)
        note("E23-FEAT-CUT 3 busy peer dropped: runs=%d hours=%.2f" % (fr, fh))
    if fh > fbudget:
        note("E23-FEAT-OVER-BUDGET %.2f h after every cut; the unsteady profile and the first-run arm on %s are never cut"
             % (fh, "/".join(sorted(set(keep_first.values())))))
    elif fcut:
        note("E23-FEAT-ESTIMATE runs=%d hours=%.2f after cuts" % (fr, fh))
else:
    fh = 0.0
for b in blocks:
    for p in [q["profile"] for q in b["profiles"]] + ["unsteady"]:
        sel = [x for x in plan if x["layout"] == b["layout"] and x["set"] == b["set"] and x["profile"] == p]
        if sel:
            r, h = cost(sel)
            pts = len({x["w"] for x in sel if x["feat"] in ("", "unsteady")})
            reps = ",".join(sorted({"%s:%d" % (x["w"], x["reps"]) for x in sel if x["feat"] in ("", "unsteady")}))
            note("E23-BLOCK %s %s %s points=%d runs=%d hours=%.2f reps=%s%s" % (
                b["layout"], b["set"], p, pts, r, h, reps, "" if (b["layout"], b["set"]) in current else " (another block)"))
note("E23-POINTS gate=%d (floor %d)" % (gate_points(plan), min_points))
if total(plan) > budget:
    note("E23-OVER-BUDGET %.1f h after every cut (cap %.1f h): the uneven set, the unsteady profile, the first-run arm "
         "on lan and %d gate points x 3 repeats are never cut" % (total(plan), budget, min_points))
note("E23-TOTAL-ESTIMATE hours=%.1f (base %.1f + feat %.2f)" % (total(plan), hours, fh))
plan = [x for x in plan if (x["layout"], x["set"]) in current]

for x in plan:
    t = max(600, int(10 * local_s(x["w"]) + 300))
    print("\t".join(["PLAN", x["set"], x["pcs"], x["layout"], x["profile"], x["delay"], x["w"],
                     str(x["reps"]), ",".join(x["arms"]), str(t), x["load"]]))
PY
}

# e23_emulated <layout> <profile> <delay>: 1 for a shaped link or a container lab.
e23_emulated() {
	if [[ "$1" == local || "$2" != lan || "$3" != 0 ]]; then echo 1; else echo 0; fi
}

# e23_row <set> <profile> <layout> <delay> <w> <system> <repeat> <run_id> [load]:
# the run's e23.csv row from its runs.jsonl record, replacing an earlier row of
# the same run_id (load idle|busy, default idle). A CSV written before a column
# existed gets the column appended, its old rows left empty there. No record (or no wall time): no row, and the reason is logged.
e23_row() {
	local out="$LAB/analysis-input/e23.csv" line rc=0
	mkdir -p "$LAB/analysis-input"
	[[ -s "$out" ]] || printf '%s\n' "$E23_COLS" >"$out"
	line="$(E23R_RUNS="$LAB/runs.jsonl" E23R_CSV="$out" E23R_EMU="$(e23_emulated "$3" "$2" "$4")" \
		E23R_COLS="$E23_COLS" python3 - "$@" <<'PY'
import csv, json, os, sys

set_, profile, layout, delay, w, system, rep, run_id = sys.argv[1:9]
load = sys.argv[9] if len(sys.argv) > 9 and sys.argv[9] else "idle"
rec = None
try:
    with open(os.environ["E23R_RUNS"]) as fh:
        for l in fh:
            if ('"run_id":"%s"' % run_id) in l:
                r = json.loads(l)
                if r.get("run_id") == run_id:
                    rec = r
except FileNotFoundError:
    pass
if rec is None:
    print("%s: no record in runs.jsonl; no row" % run_id)
    sys.exit(3)
wall = rec.get("wall_s")
if not wall:
    print("%s: no wall_s in the record (exit %s, note %s); no row" % (run_id, rec.get("exit_code"), rec.get("note")))
    sys.exit(3)
ok = 1 if rec.get("result_ok") is True else 0
msg = []
if rec.get("result_ok") is None:
    msg.append("result_ok null (no reference?) counted as 0")
gate = {"gate_choice": "", "remote_items": "", "local_items": "", "plan_pred_s": "", "plan_alone_s": ""}
if system.startswith("pipedpeer"):
    rc = rec.get("receipt")
    if not isinstance(rc, dict) or rc.get("remote_items") is None:
        msg.append("no receipt: gate fields left empty")
    else:
        ri = int(rc.get("remote_items") or 0)
        gate["remote_items"] = str(ri)
        gate["local_items"] = "" if rc.get("local_items") is None else str(rc.get("local_items"))
        gate["gate_choice"] = "distributed" if ri > 0 else "local"
        # a run's parts each carry their chunk's plan; the run's is their sum
        for k in ("plan_pred_s", "plan_alone_s"):
            vals = [p[k] for p in rc.get("parts") or [] if isinstance(p, dict) and p.get(k)]
            if vals:
                gate[k] = repr(round(float(sum(vals)), 6))
row = {"set": set_, "profile": profile, "layout": layout, "workload": w, "system": system,
       "repeat": rep, "wall_s": str(wall), "result_ok": str(ok), "run_id": run_id,
       "emulated": os.environ["E23R_EMU"], "git_commit": rec.get("git_commit") or "", "load": load,
       # the daemon version on the submit PC when the run started: the binary
       # that ran (make build stamps dev-<commit>); git_commit is the checkout
       "pp_version": rec.get("pipedpeer_version") or "", **gate}
path = os.environ["E23R_CSV"]
with open(path, newline="") as fh:
    rd = csv.DictReader(fh)
    cols = list(rd.fieldnames or [])
    rows = [r for r in rd if r["run_id"] != run_id]
added = [c for c in os.environ["E23R_COLS"].split(",") if c not in cols]
if added:
    cols += added
    msg.append("e23.csv had no column %s: appended, earlier rows empty there" % ",".join(added))
rows.append(row)
tmp = path + ".tmp"
with open(tmp, "w", newline="") as fh:
    wr = csv.DictWriter(fh, fieldnames=cols, lineterminator="\n")
    wr.writeheader()
    wr.writerows(rows)
os.replace(tmp, path)
print("; ".join(msg))
PY
	)" || rc=$?
	if ((rc == 3)); then
		lab_log "E23 $line"
		return 0
	elif ((rc != 0)); then
		lab_log "E23 $8: row not written (exit $rc): $line"
		return 0
	fi
	[[ -z "$line" ]] || lab_log "E23 $8: $line"
}

# e23_fresh <pc> <run_id>: a run dir of an unrecorded run (a crash between
# start and record) moved aside on the PC and here, so the run starts anew.
e23_fresh() {
	local pc="$1" id="$2" ans="" local_dir="$LAB/hosts/$1/runs/$2" ts
	ts="$(date +%s)"
	# shellcheck disable=SC2016  # expands on the PC
	ans="$(lab_ssh "$pc" 'd="$HOME/pipedpeer-lab/runs/'"$id"'"; if [ -e "$d" ]; then mv "$d" "$d.stale-'"$ts"'" && echo MOVED; fi')" ||
		lab_log "E23 $id: could not check $pc for a stale run dir"
	if [[ "$ans" == *MOVED* ]]; then
		lab_log "E23 $id: an unrecorded run dir on $pc moved to $id.stale-$ts (crash leftover)"
	fi
	if [[ -e "$local_dir" ]]; then
		mv "$local_dir" "$local_dir.stale-$ts"
		lab_log "E23 $id: an unrecorded fetched dir moved to $local_dir.stale-$ts"
	fi
}

E23_PCS=() E23_SHAPED=0 E23_CLUSTER_UP=0 E23_METRICS="" E23_HFILE="" E23_HOG_PC=""

# e23_hog_start: hog.sh copied to the set's busy PC and started there; logs
# HOG-START <pc> pid=... Fails (logged as a blocker) when it did not start.
e23_hog_start() {
	local pc="${E23_PCS[${E23_BUSY_PC_INDEX:-1}]:-}" out
	if [[ -z "$pc" ]]; then
		_run_blocker "E23 busy: the set has no PC number ${E23_BUSY_PC_INDEX:-1}; busy runs skipped"
		return 1
	fi
	E23_HOG_PC="$pc"
	if ! lab_rsync "$E23_D/hog.sh" "$pc:pipedpeer-lab/hog.sh" >/dev/null; then
		_run_blocker "E23 busy: could not copy hog.sh to $pc; busy runs skipped"
		return 1
	fi
	if ! out="$(lab_ssh "$pc" "bash ~/pipedpeer-lab/hog.sh start" 2>&1)" || [[ "$out" != *"HOG pid="* ]]; then
		_run_blocker "E23 busy: hog start failed on $pc ($out); busy runs skipped"
		e23_hog_stop
		return 1
	fi
	out="$(grep -m1 '^HOG pid=' <<<"$out")"
	lab_log "E23: HOG-START $pc ${out#HOG }"
}

e23_hog_stop() {
	local pc="$E23_HOG_PC" out
	[[ -n "$pc" ]] || return 0
	if out="$(lab_ssh "$pc" "bash ~/pipedpeer-lab/hog.sh stop" 2>&1)"; then
		lab_log "E23: HOG-STOP $pc $out"
	else
		lab_log "E23: HOG-STOP $pc FAILED ($out); stop it by hand: bash ~/pipedpeer-lab/hog.sh stop"
	fi
	E23_HOG_PC=""
}

# e23_first_reset <run_id>: every PC of the set loses its decision state
# (daemons stopped, E23_FIRST_RESET_GLOBS removed from its pipedpeer data dir,
# what was removed logged per PC), the daemons start again and cluster.sh
# ready waits for them. Fails when any step failed; the daemons are started
# again either way.
E23_FIRST_RESET_GLOBS="${E23_FIRST_RESET_GLOBS:-poolstats*.json poolprobe*.json probe*.json poolshared*.json sharedstats*.json}"
e23_first_reset() {
	local id="$1" pc out fail=0
	for pc in "${E23_PCS[@]}"; do
		# shellcheck disable=SC2016  # expands on the PC
		if ! out="$(lab_ssh "$pc" 'pipedpeer stop >/dev/null 2>&1 || echo "NOTE pipedpeer stop failed"; d="${XDG_DATA_HOME:-$HOME/.local/share}/pipedpeer"; rm_=""; for g in '"$E23_FIRST_RESET_GLOBS"'; do for f in "$d"/$g; do [ -e "$f" ] || continue; rm -f "$f" && rm_="$rm_ ${f##*/}"; done; done; echo "REMOVED${rm_:- nothing}"' 2>&1)"; then
			lab_log "E23 $id: RESET $pc FAILED (stop/remove): $out"
			fail=1
		else
			lab_log "E23 $id: RESET $pc removed:${out##*REMOVED}"
			grep -q '^NOTE ' <<<"$out" && lab_log "E23 $id: RESET $pc $(grep '^NOTE ' <<<"$out" | head -1)"
		fi
	done
	for pc in "${E23_PCS[@]}"; do
		if ! out="$(lab_ssh "$pc" "pipedpeer start" 2>&1)"; then
			lab_log "E23 $id: RESET $pc: pipedpeer start FAILED: $out"
			fail=1
		fi
	done
	if ! "$CLUSTER_SH" ready "${#E23_PCS[@]}" >/dev/null; then
		lab_log "E23 $id: RESET: cluster.sh ready ${#E23_PCS[@]} failed"
		fail=1
	fi
	return "$fail"
}

e23_shape_clear() {
	local pc
	for pc in "${E23_PCS[@]}"; do
		lab_ssh "$pc" "sudo bash ~/pipedpeer-lab/shape.sh clear" >/dev/null ||
			lab_log "E23: shape.sh clear failed on $pc; clear its qdisc by hand"
	done
	E23_SHAPED=0
}

# e23_shape_apply <profile> <delay_ms>: on every PC of the set, then the SHAPE
# line of each. Fails (after clearing) when any PC could not be shaped.
e23_shape_apply() {
	local prof="$1" delay="$2" pc line
	E23_SHAPED=1
	mkdir -p "$LAB/logs"
	for pc in "${E23_PCS[@]}"; do
		if ! lab_ssh "$pc" "sudo bash ~/pipedpeer-lab/shape.sh apply $prof --delay-ms $delay"; then
			_run_blocker "E23 shape apply $prof failed on $pc: profile skipped"
			e23_shape_clear
			return 1
		fi
	done
	for pc in "${E23_PCS[@]}"; do
		line="$(lab_ssh "$pc" "sudo bash ~/pipedpeer-lab/shape.sh show" | grep -m1 '^SHAPE ' || true)"
		[[ -n "$line" ]] || line="SHAPE unknown (no show line)"
		printf 'SHAPE-PC %s %s %s\n' "$pc" "$prof" "$line" | tee -a "$LAB/logs/e23-shape.log"
	done
}

e23_metrics_stop() {
	if [[ -n "$E23_METRICS" ]]; then
		"$METRICS_SH" stop "$E23_METRICS" "$E23_HFILE" || lab_log "E23: metrics stop failed"
		E23_METRICS=""
	fi
}

e23_cleanup() {
	local rc=$?
	trap - EXIT
	e23_hog_stop
	((E23_SHAPED)) && e23_shape_clear
	e23_metrics_stop
	if ((E23_CLUSTER_UP)); then
		"$CLUSTER_SH" down || lab_log "E23: cluster down failed"
	fi
	"$UPLOAD_SH" || lab_log "E23: upload failed; results stay in $LAB"
	exit "$rc"
}

# e23_set_start <set> <pcs>: the set's PCs must be the first n of hosts.tsv,
# submitter first; then the cluster comes up on them.
e23_set_start() {
	local set="$1" n first
	IFS=',' read -r -a E23_PCS <<<"$2"
	n="${#E23_PCS[@]}"
	E23_HFILE="$(lab_hosts "$n")" || { _run_blocker "E23 set $set: hosts.tsv has fewer than $n PCs"; return 1; }
	first="$(paste -sd, "$E23_HFILE")"
	if [[ "$first" != "$2" ]]; then
		_run_blocker "E23 set $set: pcs $2 are not the first $n PCs of hosts.tsv ($first); set skipped"
		return 1
	fi
	export CAMPAIGN_SUBMIT_PC="${E23_PCS[0]}"
	E23_CLUSTER_UP=1
	"$CLUSTER_SH" up "$n" || { _run_blocker "E23 set $set: cluster up $n failed; set skipped"; return 1; }
}

e23_set_end() {
	e23_hog_stop
	((E23_SHAPED)) && e23_shape_clear
	if ((E23_CLUSTER_UP)); then
		"$CLUSTER_SH" down || lab_log "E23: cluster down failed"
		E23_CLUSTER_UP=0
	fi
}

# e23_run <exp> <w> <system> <n> <repeat> <warmup> <timeout> <point>: one run,
# through the Ray guard for ray/ray-pool. Returns 3 when the guard skipped it.
e23_run() {
	local exp="$1" w="$2" sys="$3" n="$4" rep="$5" warm="$6" to="$7" point="$8" id rc=0
	[[ "$sys" == plain ]] && n=1
	id="$(_run_id "$exp" "$w" "$sys" "$n" "$rep" "$warm")"
	if ! _run_id_in_runs "$id"; then
		e23_fresh "$CAMPAIGN_SUBMIT_PC" "$id"
		if [[ "$sys" == pipedpeer-first ]] && ! e23_first_reset "$id"; then
			lab_log "E23 $id: skipped: the decision-state reset failed, so it would not be a first decision"
			E23_LAST_ID="$id"
			return 0
		fi
	fi
	if [[ -n "${E23_RAY_GUARD:-}" && ( "$sys" == ray || "$sys" == ray-pool ) ]]; then
		"$E23_RAY_GUARD" guard "$point" -- "$E23_D/e23.sh" --one "$exp" "$w" "$sys" "$n" "$rep" "$warm" "$to" || rc=$?
		if ((rc == 3)); then
			_run_blocker "RAY-STALL $point $sys: skipped for the rest of the point"
			return 3
		fi
	else
		campaign_run_one "$exp" "$w" "$sys" "$n" "$rep" "$warm" "$to" strong || rc=$?
	fi
	((rc == 0)) || lab_log "E23 $id: run ended with $rc"
	E23_LAST_ID="$id"
	return 0
}

# e23_point <set> <layout> <profile> <delay> <w> <reps> <arms> <timeout> <n> <load>
e23_point() {
	local set="$1" layout="$2" prof="$3" delay="$4" w="$5" reps="$6" to="$8" n="$9" load="${10:-idle}"
	local cond="$prof"
	[[ "$load" == busy ]] && cond="$prof-busy"
	local exp="E23-$layout-$set-$cond" point="$layout-$set-$cond-$w" sys rep rc
	local -a arms=() order=()
	local -A skip=()
	IFS=',' read -r -a arms <<<"$7"
	if [[ ! -s "$LAB/reference/$w-strong.txt" ]]; then
		campaign_run_one REF "$w" plain 1 1 0 "$to" strong || lab_log "E23 REF $w: run ended with $?"
		[[ -s "$LAB/reference/$w-strong.txt" ]] || _run_blocker "E23 $w: no reference; its runs are result_ok=0"
	fi
	if ((E23_WARMUP > 0)); then
		for sys in "${arms[@]}"; do
			[[ -n "${skip[$sys]:-}" ]] && continue
			# the first-run arm has no warm-up: its point is a cold decision
			[[ "$sys" == pipedpeer-first ]] && continue
			rc=0
			e23_run "$exp" "$w" "$sys" "$n" 0 1 "$to" "$point" || rc=$?
			((rc == 3)) && skip[$sys]=1
		done
	fi
	for ((rep = 1; rep <= reps; rep++)); do
		read -ra order <<<"$(run_shuffle "$exp-$w-$n-$rep" "${arms[@]}")"
		for sys in "${order[@]}"; do
			[[ -n "${skip[$sys]:-}" ]] && continue
			rc=0
			e23_run "$exp" "$w" "$sys" "$n" "$rep" 0 "$to" "$point" || rc=$?
			if ((rc == 3)); then
				skip[$sys]=1
				continue
			fi
			e23_row "$set" "$prof" "$layout" "$delay" "$w" "$sys" "$rep" "$E23_LAST_ID" "$load"
		done
	done
}

# e23_binary_note: the binary on the submit PC against the checkout, said
# once per call. make build stamps dev-<commit>[-dirty]; a row's git_commit is
# the checkout's HEAD and its pp_version the daemon's version.
e23_binary_note() {
	local v="${PIPEDPEER_VERSION:-}" c="${PYRUN_GIT_COMMIT:-}" msg=""
	if [[ -z $v ]]; then
		msg="no daemon version from the submit PC: rows carry an empty pp_version"
	elif [[ $v == dev ]]; then
		msg="the binary is not stamped (version dev): rows cannot name the commit it was built from"
	elif [[ $v =~ ^dev-([0-9a-f]{7}) && -n $c && ${BASH_REMATCH[1]} != "${c:0:7}" ]]; then
		msg="the binary was built from ${BASH_REMATCH[1]}, the checkout is at $c: git_commit names the checkout, pp_version the binary"
	elif [[ $v == *-dirty ]]; then
		msg="the binary ($v) was built from uncommitted changes"
	fi
	[[ -n $msg ]] || return 0
	lab_log "E23-NOTE $msg"
	printf 'E23-NOTE %s\n' "$msg"
}

e23_main() {
	local dry=0 est=0 line sys
	E23_WL="$E23_WORKLOADS" E23_REPEATS="" E23_WARMUP=1 E23_REHEARSAL=""
	while (($#)); do
		case "$1" in
			--dry-run) dry=1 ;;
			--estimate) est=1 ;;
			--workloads) E23_WL="${2:?--workloads needs a list}"; shift ;;
			--repeats) E23_REPEATS="${2:?--repeats needs a number}"; shift ;;
			--warmup) E23_WARMUP="${2:?--warmup needs a number}"; shift ;;
			--rehearsal) E23_REHEARSAL="${2:?--rehearsal needs a file}"; shift ;;
			--one)
				shift
				_load_sizes || exit 1
				campaign_run_one "$1" "$2" "$3" "$4" "$5" "$6" "$7" strong
				exit $?
				;;
			-h | --help) e23_usage; exit 0 ;;
			*) e23_usage >&2; echo "e23.sh: unknown arg $1" >&2; exit 2 ;;
		esac
		shift
	done
	[[ -s "$LAB/sets.tsv" ]] || { echo "E23-NEEDS $LAB/sets.tsv (set, pcs, layout)" >&2; exit 1; }
	local plan
	plan="$(e23_plan)" || { echo "$plan" >&2; exit 1; }
	local -a lines=()
	mapfile -t lines <<<"$plan"
	if ((dry || est)); then
		for line in "${lines[@]}"; do
			[[ "$line" == PLAN$'\t'* ]] || printf '%s\n' "$line"
		done
		if ((dry)); then
			local _p s _pcs _l p _d w _r a _t c
			for line in "${lines[@]}"; do
				[[ "$line" == PLAN$'\t'* ]] || continue
				IFS=$'\t' read -r _p s _pcs _l p _d w _r a _t c <<<"$line"
				for sys in ${a//,/ }; do printf 'RUN %s %s %s %s%s\n' "$s" "$p" "$w" "$sys" "$([[ "$c" == busy ]] && echo " busy")"; done
			done
		fi
		exit 0
	fi
	for line in "${lines[@]}"; do
		[[ "$line" == PLAN$'\t'* ]] && continue
		lab_log "$line"
		printf '%s\n' "$line"
	done
	_load_sizes || exit 1
	PYRUN_GIT_COMMIT="$(git -C "$REPO" rev-parse --short=7 HEAD 2>/dev/null || true)"
	PIPEDPEER_VERSION="$(_get_version)"
	export PYRUN_GIT_COMMIT PIPEDPEER_VERSION
	e23_binary_note
	trap e23_cleanup EXIT
	trap 'exit 130' INT
	trap 'exit 143' TERM

	local cur_set="" cur_prof="" cur_load="idle" set_ok=0 prof_ok=0 load_ok=1 _p s pcs l p d w r a t c
	for line in "${lines[@]}"; do
		[[ "$line" == PLAN$'\t'* ]] || continue
		IFS=$'\t' read -r _p s pcs l p d w r a t c <<<"$line"
		c="${c:-idle}"
		if [[ "$s" != "$cur_set" ]]; then
			e23_metrics_stop
			[[ -n "$cur_set" ]] && e23_set_end
			cur_set="$s" cur_prof="" cur_load="idle" load_ok=1 set_ok=0
			e23_set_start "$s" "$pcs" && set_ok=1
		fi
		((set_ok)) || continue
		if [[ "$p" != "$cur_prof" ]]; then
			e23_metrics_stop
			e23_hog_stop
			cur_load="idle" load_ok=1
			cur_prof="$p" prof_ok=0
			e23_shape_apply "$p" "$d" && prof_ok=1
			if ((prof_ok)); then
				if "$METRICS_SH" start "E23-$l-$s-$p" "$E23_HFILE"; then
					E23_METRICS="E23-$l-$s-$p"
				else
					lab_log "E23: metrics start failed; runs go on without host metrics"
				fi
			fi
		fi
		((prof_ok)) || continue
		if [[ "$c" != "$cur_load" ]]; then
			cur_load="$c" load_ok=1
			if [[ "$c" == busy ]]; then
				e23_hog_start || load_ok=0
			else
				e23_hog_stop
			fi
		fi
		((load_ok)) || continue
		e23_point "$s" "$l" "$p" "$d" "$w" "$r" "$a" "$t" "${#E23_PCS[@]}" "$c"
	done
	e23_metrics_stop
	[[ -z "$cur_set" ]] || e23_set_end
	echo "E23-DONE"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
	e23_main "$@"
fi
