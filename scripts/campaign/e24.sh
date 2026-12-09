#!/usr/bin/env bash
# e24.sh: E24, the scale experiment. On the machine set "scale" (the submitter
# plus N peers, grown in place between calls) it runs four workload points on
# each arm, for every link profile of that N:
#   NOOP    10,000 trivial tasks (task throughput); Pipedpeer runs forced only,
#           since its gate declines work this small by design
#   STRONG  a fixed 1200 core-seconds at a 500 ms grain (speedup, efficiency);
#           plain (the submitter alone) is its baseline
#   WEAK    60 s of work per core of the set (per-peer time)
#   COLD    a short map run right after the peers' workers were stopped and,
#           for Pipedpeer, their closure purged (environment distribution)
# Arms: plain (STRONG, lan only, once for the whole block), pipedpeer (gate
# decides; STRONG and WEAK), pipedpeer-force, ray, dask.
#
#   e24.sh [--dry-run] [--estimate] [--workloads a,b] [--repeats k] [--warmup k] [-h]
#   e24.sh --one <exp> <w> <system> <n> <repeat> <warmup 0|1> <timeout_s> <mode>
#
# Environment:
#   E24_N_PEERS   N of this call (default: every PC of the set but the submitter)
#   E24_NS        the Ns of the whole block, for --estimate and --dry-run (4 8 16 32)
#   E24_CABLE_NS  the Ns that also run the cable profile (16)
#   E24_BUDGET_H  block budget in hours (4); E24_RUN_OVERHEAD_S per run (15)
#   E24_PEER_CORES  cores of a peer when hosts.tsv has no column 5 (2)
#   E23_RAY_GUARD the Ray watchdog, as in e23.sh
#
# Inputs, under $LAB: sets.tsv (the row of set E24_SET, default scale: pcs a
# comma list, submitter first; the call uses the submitter and the first N
# peers, which must be the first N+1 PCs of hosts.tsv), profiles.tsv
# (profile<TAB>delay_ms; absent: lan at delay 0) and sizes.env (calibrate.sh).
#
# Plan: lan at every N, cable at E24_CABLE_NS too; 3 repeats, 5 for STRONG at
# N >= 32 (plain keeps 3); one warm-up per (N, profile, system), on the first
# workload that system runs (COLD and plain have none). --estimate prints the
# run count and hours of the whole block; over E24_BUDGET_H it cuts, in this
# order and logging each: cable at N=16 (every E24_CABLE_NS), then the smallest
# N's repeats 3 -> 2. A run uses the same plan.
#
# COLD, per run: Pipedpeer stops the peers' daemons and purges the closure of
# its latest run at this N from them (e19.sh's purge); Ray and Dask stop their
# workers (cluster.sh down). Then t0 is read on the submitter, the cluster is
# brought up with that system alone and the run starts. join_s = the run's end
# - t0: from "peers exist" to the run done, every core having had work. The
# whole cluster comes back up after the COLD point.
#
# Output: analysis-input/e24.csv, one row per measured run, columns E24_COLS.
# n_peers is 0 for plain. A run with no record, or a Pipedpeer run with no
# receipt, gets no row and a log line. WEAK has no reference (its size grows
# with N): its result_ok is the majority checksum of the WEAK runs at that N.
# The raw runs stay as for E23: runs.jsonl and hosts/<submitter>/runs/<run_id>/.
# Run ids: E24-<layout>-<set>-<profile>-<w>-<system>-n<N+1>-r<k>; an id already
# in runs.jsonl is skipped, so a crashed or grown call resumes.
# shellcheck disable=SC2153  # CLUSTER_SH, METRICS_SH, UPLOAD_SH come from run.sh
set -euo pipefail
E24_D="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# e23.sh brings lib.sh and run.sh, and the shaping and stale-run helpers;
# e19.sh the closure purge.
# shellcheck source=/dev/null
. "$E24_D/e23.sh"
# shellcheck source=/dev/null
. "$E24_D/e19.sh"
E24_COLS="set,n_peers,profile,workload,system,repeat,wall_s,result_ok,run_id,gate_choice,remote_items,local_items,join_s,emulated,git_commit,pp_version"
E24_WORKLOADS="NOOP,WEAK,STRONG,COLD"
E24_PLAIN_REPS=3

e24_usage() {
	cat <<'USAGE'
usage: e24.sh [--dry-run] [--estimate] [--workloads a,b] [--repeats k] [--warmup k] [-h]
Runs E24 at N = $E24_N_PEERS on $LAB/sets.tsv; see the header of this file.
USAGE
}

# e24_plan: "PLAN<TAB>n_peers<TAB>profile<TAB>workload<TAB>repeats<TAB>arms
# <TAB>timeout_s" lines for every N of the block (after the budget cuts), the
# E24-ESTIMATE / E24-CUT / E24-NOTE lines that explain it and, with
# E24P_DRY=1, one "RUN <N> <profile> <workload> <system>" line per arm.
e24_plan() {
	E24P_SIZES="$LAB/sizes.env" E24P_NS="$E24_NS_EFF" E24P_CABLE="${E24_CABLE_NS-16}" \
		E24P_WORKLOADS="$E24_WL" E24P_REPEATS="$E24_REPEATS" E24P_WARMUP="$E24_WARMUP" \
		python3 - <<'PY'
import os, re, sys

env = os.environ
sizes = {}
if os.path.exists(env["E24P_SIZES"]):
    for l in open(env["E24P_SIZES"]):
        m = re.match(r"^([A-Z0-9_]+)=(\S+)", l)
        if m:
            sizes[m.group(1)] = m.group(2)
else:
    print("E24-NOTE no sizes.env: estimates use BENCH_PROCS=4")
procs = int(sizes.get("BENCH_PROCS", "4") or 4)
peer_cores = int(env.get("E24_PEER_CORES", "2"))
strong_s = float(env.get("E24_STRONG_CORE_S", "1200"))
weak_s = float(env.get("E24_WEAK_CORE_S", "60"))
noop_s = float(env.get("E24_NOOP_EST_S", "30"))
cold_s = float(env.get("E24_COLD_EST_S", "120"))
cold_items = float(env.get("E24_COLD_ITEMS", "160"))
overhead = float(env.get("E24_RUN_OVERHEAD_S", "15"))
budget = float(env.get("E24_BUDGET_H", "4"))
ns = sorted({int(x) for x in env["E24P_NS"].split()})
if not ns:
    sys.exit("E24-ERROR no N to plan (E24_NS)")
cable = {int(x) for x in env["E24P_CABLE"].split()}
workloads = [w for w in env["E24P_WORKLOADS"].split(",") if w]
for w in workloads:
    if w not in ("NOOP", "WEAK", "STRONG", "COLD"):
        sys.exit("E24-ERROR unknown workload %s" % w)
warm = int(env["E24P_WARMUP"])
override = env["E24P_REPEATS"]


def arms(w, p):
    if w == "NOOP" or w == "COLD":
        return ["pipedpeer-force", "ray", "dask"]
    a = ["pipedpeer", "pipedpeer-force", "ray", "dask"]
    if w == "STRONG" and p == "lan":
        a = ["plain"] + a
    return a


def est(w, s, n):
    cores = procs + n * peer_cores
    if w == "STRONG":
        return strong_s / (procs if s == "plain" else cores)
    if w == "WEAK":
        return weak_s
    if w == "NOOP":
        return noop_s
    return cold_s + cold_items / cores


plan = []
for n in ns:
    for p in ["lan"] + (["cable"] if n in cable else []):
        for w in workloads:
            reps = int(override) if override else (5 if w == "STRONG" and n >= 32 else 3)
            plan.append(dict(n=n, p=p, w=w, reps=reps, arms=arms(w, p)))


def runs_of(pl):
    """(n, p, w, system, runs) per arm; plain once for the block, warm-ups once
    per (N, profile, system) on its first workload, none for COLD or plain."""
    out, plain_done, warmed = [], False, set()
    for x in pl:
        for s in x["arms"]:
            if s == "plain":
                if plain_done:
                    continue
                plain_done = True
                k = min(x["reps"], 3) if not override else x["reps"]
                out.append((x, s, k + 1))  # + the reference run
                continue
            k = x["reps"]
            if warm and x["w"] != "COLD" and (x["n"], x["p"], s) not in warmed:
                warmed.add((x["n"], x["p"], s))
                k += warm
            out.append((x, s, k))
    return out


def cost(pl):
    rs = runs_of(pl)
    runs = sum(k for _, _, k in rs)
    secs = sum(k * (est(x["w"], s, x["n"]) + overhead) for x, s, k in rs)
    return runs, secs / 3600
runs, hours = cost(plan)
print("E24-ESTIMATE runs=%d hours=%.1f (budget %.1f h, %.0f s overhead per run, N in %s)"
      % (runs, hours, budget, overhead, " ".join(map(str, ns))))
cut = False
if hours > budget:
    drop = [x for x in plan if x["p"] == "cable"]
    if drop:
        plan = [x for x in plan if x["p"] != "cable"]
        runs, hours = cost(plan)
        cut = True
        print("E24-CUT 1 cable at N=%s dropped: runs=%d hours=%.1f"
              % (",".join(sorted({str(x["n"]) for x in drop})), runs, hours))
    else:
        print("E24-CUT 1 cable: not in the plan, nothing to cut")
if hours > budget:
    hit = [x for x in plan if x["n"] == ns[0] and x["reps"] == 3]
    for x in hit:
        x["reps"] = 2
    runs, hours = cost(plan)
    cut = cut or bool(hit)
    print("E24-CUT 2 N=%d repeats 3 -> 2: runs=%d hours=%.1f" % (ns[0], runs, hours))
if cut:
    print("E24-ESTIMATE runs=%d hours=%.1f after cuts" % (runs, hours))
if hours > budget:
    print("E24-OVER-BUDGET %.1f h after every cut" % hours)
for x in plan:
    t = max(600, int(10 * max(est(x["w"], s, x["n"]) for s in x["arms"]) + 300))
    print("\t".join(["PLAN", str(x["n"]), x["p"], x["w"], str(x["reps"]), ",".join(x["arms"]), str(t)]))
if env.get("E24P_DRY") == "1":
    for x, s, _ in runs_of(plan):
        print("RUN %d %s %s %s" % (x["n"], x["p"], x["w"], s))
PY
}

# e24_row <set> <n_peers> <profile> <layout> <delay> <w> <system> <repeat> <run_id>:
# the run's e24.csv row from its runs.jsonl record, replacing an earlier row of
# the same run_id; then the WEAK rows' result_ok by majority. No record, no
# wall time, or a Pipedpeer run with no receipt: no row, and the reason logged.
e24_row() {
	local out="$LAB/analysis-input/e24.csv" line rc=0
	mkdir -p "$LAB/analysis-input"
	[[ -s "$out" ]] || printf '%s\n' "$E24_COLS" >"$out"
	line="$(E24R_RUNS="$LAB/runs.jsonl" E24R_CSV="$out" E24R_T0="$LAB/e24-cold-t0.tsv" \
		E24R_COLS="$E24_COLS" E24R_EMU="$(e23_emulated "$4" "$3" "$5")" python3 - "$@" <<'PY'
import collections, csv, json, os, sys

set_, n_peers, profile, layout, delay, w, system, rep, run_id = sys.argv[1:10]
runs = os.environ["E24R_RUNS"]


def records(match):
    """Records of runs.jsonl whose raw line contains every string in match."""
    out = {}
    try:
        with open(runs) as fh:
            for l in fh:
                if all(m in l for m in match):
                    r = json.loads(l)
                    out[r.get("run_id")] = r
    except FileNotFoundError:
        pass
    return out


rec = records(['"run_id":"%s"' % run_id]).get(run_id)
if rec is None:
    print("%s: no record in runs.jsonl; no row" % run_id)
    sys.exit(3)
wall = rec.get("wall_s")
if not wall:
    print("%s: no wall_s in the record (exit %s, note %s); no row" % (run_id, rec.get("exit_code"), rec.get("note")))
    sys.exit(3)
msg = []
gate = {"gate_choice": "", "remote_items": "", "local_items": ""}
if system.startswith("pipedpeer"):
    rc = rec.get("receipt")
    if not isinstance(rc, dict) or rc.get("remote_items") is None:
        print("%s: no receipt; no row" % run_id)
        sys.exit(3)
    ri = int(rc.get("remote_items") or 0)
    gate = {"gate_choice": "distributed" if ri > 0 else "local", "remote_items": str(ri),
            "local_items": "" if rc.get("local_items") is None else str(rc.get("local_items"))}
    if w == "COLD":
        peers = sorted(k for k in (rc.get("by_where") or {}) if str(k).startswith("peer:"))
        if len(peers) < int(n_peers):
            msg.append("COLD-PEERS only %d of %s peers ran a part" % (len(peers), n_peers))
join = ""
if w == "COLD":
    t0 = None
    try:
        for l in open(os.environ["E24R_T0"]):
            f = l.split()
            if len(f) == 2 and f[0] == run_id:
                t0 = int(f[1])
    except FileNotFoundError:
        pass
    if t0 is None or not rec.get("end_ns"):
        msg.append("COLD without a t0 or an end time: join_s empty")
    else:
        join = repr(round((int(rec["end_ns"]) - t0) / 1e9, 3))
ok = 1 if rec.get("result_ok") is True else 0
if rec.get("result_ok") is None and w != "WEAK":
    msg.append("result_ok null (no reference?) counted as 0")
row = {"set": set_, "n_peers": "0" if system == "plain" else n_peers, "profile": profile,
       "workload": w, "system": system, "repeat": rep, "wall_s": str(wall), "result_ok": str(ok),
       "run_id": run_id, "join_s": join, "emulated": os.environ["E24R_EMU"],
       "git_commit": rec.get("git_commit") or "",
       # the daemon version on the submit PC when the run started: the binary
       # that ran (make build stamps dev-<commit>); git_commit is the checkout
       "pp_version": rec.get("pipedpeer_version") or "", **gate}
path = os.environ["E24R_CSV"]
with open(path, newline="") as fh:
    rd = csv.DictReader(fh)
    cols = list(rd.fieldnames or [])
    rows = [r for r in rd if r["run_id"] != run_id]
added = [c for c in os.environ["E24R_COLS"].split(",") if c not in cols]
if added:
    cols += added
    msg.append("e24.csv had no column %s: appended, earlier rows empty there" % ",".join(added))
rows.append(row)

# WEAK: no reference, so the majority checksum among the WEAK runs at one N
# is the truth; a failed run, a run with no checksum, and every run of an N
# whose top checksums tie, are 0.
weak = [r for r in rows if r["workload"] == "WEAK"]
if weak:
    recs = records(['"workload":"WEAK"'])


    def ck(rid):
        r = recs.get(rid)
        if not r or r.get("exit_code") != 0:
            return None
        for tok in ((r.get("result_lines") or [""])[0]).split():
            if tok.startswith("checksum="):
                return tok
        return None


    by_n = collections.defaultdict(list)
    for r in weak:
        by_n[r["n_peers"]].append(r)
    for n, rs in by_n.items():
        counts = collections.Counter(c for c in (ck(r["run_id"]) for r in rs) if c)
        top = counts.most_common(2)
        best = top[0][0] if top and (len(top) == 1 or top[0][1] > top[1][1]) else None
        if top and best is None:
            msg.append("WEAK at N=%s: checksums tie (%s), every row 0" % (n, dict(counts)))
        for r in rs:
            r["result_ok"] = "1" if best is not None and ck(r["run_id"]) == best else "0"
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
		lab_log "E24 $line"
		return 0
	elif ((rc != 0)); then
		lab_log "E24 $9: row not written (exit $rc): $line"
		return 0
	fi
	[[ -z "$line" ]] || lab_log "E24 $9: $line"
}

# e24_last_pp_start <n>: start_ns of the latest Pipedpeer E24 run on n PCs
# (its job names the closure COLD purges); empty when there is none.
e24_last_pp_start() {
	python3 - "$LAB/runs.jsonl" "$1" <<'PY'
import json, sys
best = None
try:
    for l in open(sys.argv[1]):
        if '"experiment":"E24-' in l and '"system":"pipedpeer' in l:
            r = json.loads(l)
            if r.get("n") == int(sys.argv[2]) and r.get("start_ns"):
                best = r["start_ns"]
except FileNotFoundError:
    pass
print(best or "")
PY
}

# e24_cold_prep <system> <n> <run_id>: workers stopped (and, for Pipedpeer,
# the closure purged on every peer), t0 read on the submitter and saved, the
# cluster up with that system alone. Fails when the cluster does not come up.
e24_cold_prep() {
	local sys="$1" n="$2" id="$3" pc closure t0 res
	if [[ "$sys" == pipedpeer* ]]; then
		closure="$(e19_closure_path "$(e24_last_pp_start "$n")")"
		for pc in "${E24_PCS[@]:1}"; do
			lab_ssh "$pc" "pipedpeer stop" >/dev/null 2>&1 || lab_log "E24 $id: pipedpeer stop failed on $pc"
			res="$(e19_purge_and_probe "$pc" "$closure" "$id")"
			lab_log "E24 $id: purge on $pc warm|purged|closure bytes = ${res:-unknown}"
		done
	else
		"$CLUSTER_SH" down >/dev/null || lab_log "E24 $id: cluster down failed; $sys workers may be warm"
	fi
	t0="$(lab_ssh "$CAMPAIGN_SUBMIT_PC" 'date +%s%N')" || t0=""
	if [[ ! "$t0" =~ ^[0-9]+$ ]]; then
		lab_log "E24 $id: no clock reading on $CAMPAIGN_SUBMIT_PC; t0 from this machine"
		t0="$(date +%s%N)"
	fi
	printf '%s %s\n' "$id" "$t0" >>"$LAB/e24-cold-t0.tsv"
	local csys="$sys"
	[[ "$sys" == pipedpeer* ]] && csys=pipedpeer
	E24_CLUSTER_UP=1
	"$CLUSTER_SH" up "$n" --systems "$csys" || {
		_run_blocker "E24 $id: cluster up $n --systems $csys failed; run skipped"
		return 1
	}
}

# e24_run <exp> <w> <system> <n> <repeat> <warmup> <timeout> <mode> <point>:
# one run, through the Ray guard for ray. Returns 3 when the guard skipped it.
e24_run() {
	local exp="$1" w="$2" sys="$3" n="$4" rep="$5" warm="$6" to="$7" mode="$8" point="$9" id rc=0
	[[ "$sys" == plain ]] && n=1
	id="$(_run_id "$exp" "$w" "$sys" "$n" "$rep" "$warm")"
	E24_LAST_ID="$id"
	if _run_id_in_runs "$id"; then
		return 0
	fi
	e23_fresh "$CAMPAIGN_SUBMIT_PC" "$id"
	if [[ "$w" == COLD && "$warm" == 0 ]]; then
		e24_cold_prep "$sys" "$n" "$id" || return 0
	fi
	if [[ -n "${E23_RAY_GUARD:-}" && "$sys" == ray ]]; then
		"$E23_RAY_GUARD" guard "$point" -- "$E24_D/e24.sh" --one "$exp" "$w" "$sys" "$n" "$rep" "$warm" "$to" "$mode" || rc=$?
		if ((rc == 3)); then
			_run_blocker "RAY-STALL $point $sys: skipped for the rest of the point"
			return 3
		fi
	else
		campaign_run_one "$exp" "$w" "$sys" "$n" "$rep" "$warm" "$to" "$mode" || rc=$?
	fi
	((rc == 0)) || lab_log "E24 $id: run ended with $rc"
	return 0
}

# e24_point <n_peers> <profile> <delay> <w> <reps> <arms> <timeout>
e24_point() {
	local np="$1" prof="$2" delay="$3" w="$4" reps="$5" to="$7" n=$(($1 + 1))
	local exp="E24-$E24_LAYOUT-$E24_SET-$prof" point="E24-$E24_LAYOUT-$E24_SET-$prof-$w-n$(($1 + 1))"
	local mode=strong sys rep rc
	local -a arms=() order=()
	local -A skip=()
	[[ "$w" == WEAK ]] && mode=weak
	IFS=',' read -r -a arms <<<"$6"
	if [[ "$w" == STRONG || "$w" == COLD ]] && [[ ! -s "$LAB/reference/$w-strong.txt" ]]; then
		campaign_run_one REF "$w" plain 1 1 0 "$to" strong || lab_log "E24 REF $w: run ended with $?"
		[[ -s "$LAB/reference/$w-strong.txt" ]] || _run_blocker "E24 $w: no reference; its runs are result_ok=0"
	fi
	if ((E24_WARMUP > 0)) && [[ "$w" != COLD ]]; then
		for sys in "${arms[@]}"; do
			[[ "$sys" == plain || -n "${E24_WARMED[$np|$prof|$sys]:-}" ]] && continue
			E24_WARMED[$np|$prof|$sys]=1
			rc=0
			e24_run "$exp" "$w" "$sys" "$n" 0 1 "$to" "$mode" "$point" || rc=$?
			((rc == 3)) && skip[$sys]=1
		done
	fi
	for ((rep = 1; rep <= reps; rep++)); do
		read -ra order <<<"$(run_shuffle "$exp-$w-$n-$rep" "${arms[@]}")"
		for sys in "${order[@]}"; do
			[[ -n "${skip[$sys]:-}" ]] && continue
			[[ "$sys" == plain ]] && ((rep > E24_PLAIN_REPS)) && continue
			rc=0
			e24_run "$exp" "$w" "$sys" "$n" "$rep" 0 "$to" "$mode" "$point" || rc=$?
			if ((rc == 3)); then
				skip[$sys]=1
				continue
			fi
			e24_row "$E24_SET" "$np" "$prof" "$E24_LAYOUT" "$delay" "$w" "$sys" "$rep" "$E24_LAST_ID"
		done
	done
	if [[ "$w" == COLD ]]; then
		"$CLUSTER_SH" up "$n" || _run_blocker "E24 N=$np: the full cluster did not come back after COLD"
	fi
}

E24_CLUSTER_UP=0
declare -A E24_WARMED=()

e24_cleanup() {
	local rc=$?
	trap - EXIT
	((E23_SHAPED)) && e23_shape_clear
	e23_metrics_stop
	if ((E24_CLUSTER_UP)); then
		"$CLUSTER_SH" down || lab_log "E24: cluster down failed"
	fi
	"$UPLOAD_SH" || lab_log "E24: upload failed; results stay in $LAB"
	exit "$rc"
}

# e24_set: E24_SET, E24_LAYOUT and E24_ALL_PCS from sets.tsv.
e24_set() {
	local row
	row="$(awk -F'\t' -v s="${E24_SET:-scale}" '
		NR == 1 || /^#/ || NF < 3 { next }
		!first { first = $0 }
		$1 == s { print; found = 1; exit }
		END { if (!found && first) print first }' "$LAB/sets.tsv")"
	[[ -n "$row" ]] || { echo "E24-NEEDS a set row in $LAB/sets.tsv" >&2; return 1; }
	IFS=$'\t' read -r E24_SET E24_ALL_PCS E24_LAYOUT <<<"$row"
	[[ "$E24_SET" == "${E24_SET_WANT:-scale}" ]] ||
		echo "E24-NOTE sets.tsv has no set ${E24_SET_WANT:-scale}; using $E24_SET" >&2
}

# e24_cores: the submitter's BENCH_PROCS plus each peer's usable cores (the
# cgroup-aware probe, lab_usable_cpus; else hosts.tsv column 5, which is the
# host's nproc in the container lab and absent on GCP; else E24_PEER_CORES)
# for the WEAK size.
e24_cores() {
	local pc c total="${BENCH_PROCS:?BENCH_PROCS not in sizes.env}"
	for pc in "${E24_PCS[@]:1}"; do
		if c="$(lab_usable_cpus "$pc")"; then
			total=$((total + c))
			continue
		fi
		c="$(awk -F'\t' -v pc="$pc" '$1 == pc { print $5; exit }' "$LAB/hosts.tsv")"
		[[ "$c" =~ ^[0-9]+$ ]] && lab_log "E24: $pc usable CPUs unreadable; WEAK counts hosts.tsv nproc $c"
		if [[ ! "$c" =~ ^[0-9]+$ ]]; then
			c="${E24_PEER_CORES:-2}"
			lab_log "E24: no core count for $pc in hosts.tsv; WEAK counts it as $c"
		fi
		total=$((total + c))
	done
	printf '%s\n' "$total"
}

e24_main() {
	local dry=0 est=0 line
	E24_WL="$E24_WORKLOADS" E24_REPEATS="" E24_WARMUP=1
	while (($#)); do
		case "$1" in
			--dry-run) dry=1 ;;
			--estimate) est=1 ;;
			--workloads) E24_WL="${2:?--workloads needs a list}"; shift ;;
			--repeats) E24_REPEATS="${2:?--repeats needs a number}"; shift ;;
			--warmup) E24_WARMUP="${2:?--warmup needs a number}"; shift ;;
			--one)
				shift
				_load_sizes || exit 1
				campaign_run_one "$1" "$2" "$3" "$4" "$5" "$6" "$7" "$8"
				exit $?
				;;
			-h | --help) e24_usage; exit 0 ;;
			*) e24_usage >&2; echo "e24.sh: unknown arg $1" >&2; exit 2 ;;
		esac
		shift
	done
	[[ -s "$LAB/sets.tsv" ]] || { echo "E24-NEEDS $LAB/sets.tsv (set, pcs, layout)" >&2; exit 1; }
	E24_SET_WANT="${E24_SET:-scale}"
	e24_set || exit 1
	local -a all=()
	IFS=',' read -r -a all <<<"$E24_ALL_PCS"
	local np="${E24_N_PEERS:-$((${#all[@]} - 1))}"
	E24_NS_EFF="${E24_NS:-4 8 16 32}"
	# a call at an N outside the block still has a plan
	[[ -z "${E24_N_PEERS:-}" || " $E24_NS_EFF " == *" $np "* ]] || E24_NS_EFF+=" $np"
	local plan
	plan="$(E24P_DRY="$dry" e24_plan)" || { echo "$plan" >&2; exit 1; }
	local -a lines=()
	mapfile -t lines <<<"$plan"
	if ((dry || est)); then
		for line in "${lines[@]}"; do
			[[ "$line" == PLAN$'\t'* ]] || printf '%s\n' "$line"
		done
		exit 0
	fi
	for line in "${lines[@]}"; do
		[[ "$line" == PLAN$'\t'* ]] && continue
		lab_log "$line"
		printf '%s\n' "$line"
	done
	local n=$((np + 1)) hfile first
	if ((np < 1 || n > ${#all[@]})); then
		_run_blocker "E24 set $E24_SET: N=$np peers asked, the set has $((${#all[@]} - 1))"
		exit 1
	fi
	E24_PCS=("${all[@]:0:$n}")
	hfile="$(lab_hosts "$n")" || { _run_blocker "E24 set $E24_SET: hosts.tsv has fewer than $n PCs"; exit 1; }
	first="$(paste -sd, "$hfile")"
	if [[ "$first" != "$(IFS=,; echo "${E24_PCS[*]}")" ]]; then
		_run_blocker "E24 set $E24_SET: pcs $(IFS=,; echo "${E24_PCS[*]}") are not the first $n PCs of hosts.tsv ($first); not run"
		exit 1
	fi
	# shellcheck disable=SC2034 # read by the e23.sh functions this script sources
	E23_PCS=("${E24_PCS[@]}") E23_HFILE="$hfile"
	_load_sizes || exit 1
	E24_CORES="$(e24_cores)"
	export E24_CORES
	lab_log "E24 N=$np: PCs ${E24_PCS[*]}, $E24_CORES cores"
	PYRUN_GIT_COMMIT="$(git -C "$REPO" rev-parse --short=7 HEAD 2>/dev/null || true)"
	export CAMPAIGN_SUBMIT_PC="${E24_PCS[0]}"
	PIPEDPEER_VERSION="$(_get_version)"
	export PYRUN_GIT_COMMIT PIPEDPEER_VERSION
	e23_binary_note
	trap e24_cleanup EXIT
	trap 'exit 130' INT
	trap 'exit 143' TERM

	E24_CLUSTER_UP=1
	"$CLUSTER_SH" up "$n" || { _run_blocker "E24 N=$np: cluster up $n failed; not run"; exit 1; }
	local -A delay_of=()
	local pf dl
	if [[ -s "$LAB/profiles.tsv" ]]; then
		while IFS=$'\t' read -r pf dl; do
			[[ -n "$pf" && "$pf" != profile && "$pf" != \#* ]] && delay_of[$pf]="${dl:-0}"
		done <"$LAB/profiles.tsv"
	else
		lab_log "E24: no profiles.tsv: lan at delay 0"
		delay_of[lan]=0
	fi
	local cur_prof="" prof_ok=0 _p lnp p w r a t
	for line in "${lines[@]}"; do
		[[ "$line" == PLAN$'\t'* ]] || continue
		IFS=$'\t' read -r _p lnp p w r a t <<<"$line"
		[[ "$lnp" == "$np" ]] || continue
		if [[ "$p" != "$cur_prof" ]]; then
			e23_metrics_stop
			cur_prof="$p" prof_ok=0
			if [[ -z "${delay_of[$p]+x}" ]]; then
				_run_blocker "E24 N=$np: profile $p is not in profiles.tsv; skipped"
				continue
			fi
			e23_shape_apply "$p" "${delay_of[$p]}" && prof_ok=1
			if ((prof_ok)); then
				if "$METRICS_SH" start "E24-$E24_LAYOUT-$E24_SET-$p-n$n" "$hfile"; then
					# shellcheck disable=SC2034 # read by the e23.sh functions this script sources
					E23_METRICS="E24-$E24_LAYOUT-$E24_SET-$p-n$n"
				else
					lab_log "E24: metrics start failed; runs go on without host metrics"
				fi
			fi
		fi
		((prof_ok)) || continue
		e24_point "$np" "$p" "${delay_of[$p]}" "$w" "$r" "$a" "$t"
	done
	e23_metrics_stop
	((E23_SHAPED)) && e23_shape_clear
	"$CLUSTER_SH" down || lab_log "E24: cluster down failed"
	E24_CLUSTER_UP=0
	echo "E24-DONE N=$np"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
	e24_main "$@"
fi
