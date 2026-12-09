#!/usr/bin/env python3
"""Interception start-up cost, measured with enough repeats for an interval.

Three questions, each a pair of conditions timed as whole interpreter runs
(wall time of a child python3, taken by this process):

  startup   a 200-item Pool.map of a trivial function (the job of
            scripts/bench-shim-d2.sh): plain python3 against the shim enabled
            with no cluster configured.
  declined  docs/benchmarks/workloads/pool_idle.py, a 16-item Pool.map the cost
            model must decline: the shim is told a three-node cluster exists
            (PIPEDPEER_CLOSURE_NODES=3, a daemon URL nobody listens on), so it
            runs its measuring head and the dispatch-floor decision; against
            the same PYTHONPATH with PIPEDPEER_SHIM=0. Every enabled run must
            write a receipt with dispatched_items == 0 and a pool.map
            decision priced under the dispatch floor, or the run fails.
  patching  the startup job with libraries patched on first import (the shim
            as shipped) against patching at start-up (a sitecustomize wrapper
            that imports numpy, pandas, torch and joblib, whichever are
            installed, right after the shim installs, as the earlier design
            did); plain python3 is the reference for both.

Every condition gets --warmup discarded runs, then --repeat measured runs,
interleaved in a shuffled order per round so drift hits all conditions alike.
Medians carry 95% percentile-bootstrap intervals (scipy.stats.bootstrap);
ratios are ratios of medians with a two-sample bootstrap interval.

The shim is taken from a git ref (default HEAD, via git archive) so the result
names one commit; --worktree uses the working tree instead and says so.
Scratch files go under $XDG_CACHE_HOME/pipedpeer-bench (default ~/.cache).

  python3 bench/interception-startup/run.py            # measure + write outputs
  python3 bench/interception-startup/run.py --render   # outputs from the JSON
"""
import argparse
import datetime
import io
import json
import os
import pathlib
import platform
import random
import shutil
import statistics
import subprocess
import sys
import tarfile
import tempfile
import time

ROOT = pathlib.Path(__file__).resolve().parents[2]
SHIM_REL = "src/internal/nixgen/shim"
POOL_IDLE = ROOT / "docs/benchmarks/workloads/pool_idle.py"
RAW_JSON = ROOT / "docs/benchmarks/raw/interception-startup.json"
DOC_MD = ROOT / "docs/benchmarks/interception-startup.md"
TEX = ROOT / "docs/paper/ccpe/generated/interception.tex"
EAGER_LIBS = ("numpy", "pandas", "torch", "joblib")

WORK_PY = '''import multiprocessing
from workmod import double
if __name__ == "__main__":
    p = multiprocessing.Pool(2)
    r = p.map(double, range(200))
    p.close()
    assert r == [x * 2 for x in range(200)], r
'''
WORKMOD_PY = "def double(x):\n    return x * 2\n"
# Runs the shipped shim, then imports the libraries at start-up, which fires
# their deferred patches at once: the cost the earlier eager design paid.
EAGER_SITE = '''import importlib.util, os, sys
_shim = os.environ["PP_BENCH_SHIM_DIR"]
sys.path.insert(0, _shim)
_spec = importlib.util.spec_from_file_location("_pp_real_site", os.path.join(_shim, "sitecustomize.py"))
_mod = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_mod)
for _name in os.environ["PP_BENCH_EAGER"].split(","):
    if _name:
        __import__(_name)
'''


def cache_root():
    base = os.environ.get("XDG_CACHE_HOME") or os.path.join(os.path.expanduser("~"), ".cache")
    d = pathlib.Path(base) / "pipedpeer-bench"
    d.mkdir(parents=True, exist_ok=True)
    return d


def git(*args):
    return subprocess.run(["git", "-C", str(ROOT), *args], check=True,
                          capture_output=True, text=True).stdout.strip()


def stage_shim(dest, ref):
    """Copy the shim at ref (or the working tree when ref is None) to dest/shim."""
    if ref is None:
        shutil.copytree(ROOT / SHIM_REL, dest / "shim",
                        ignore=shutil.ignore_patterns("__pycache__", "tests", "bench"))
        return
    blob = subprocess.run(["git", "-C", str(ROOT), "archive", "--format=tar", ref, SHIM_REL],
                          check=True, capture_output=True).stdout
    with tarfile.open(fileobj=io.BytesIO(blob)) as tf:
        tf.extractall(dest / "archive", filter="data")
    shutil.move(str(dest / "archive" / SHIM_REL), str(dest / "shim"))


def cpu_model():
    try:
        for line in pathlib.Path("/proc/cpuinfo").read_text().splitlines():
            if line.startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError as e:
        print(f"warning: cannot read /proc/cpuinfo: {e}", file=sys.stderr)
    return platform.processor() or "unknown"


def available(mods):
    have = []
    for m in mods:
        r = subprocess.run([sys.executable, "-c", f"import {m}"], capture_output=True)
        if r.returncode == 0:
            have.append(m)
        else:
            print(f"note: {m} not importable by {sys.executable}; eager condition omits it",
                  file=sys.stderr)
    return have


def build_conditions(work, shim, eager_dir, receipt_dir, eager_libs):
    base = {k: v for k, v in os.environ.items() if not k.startswith("PIPEDPEER_")}
    base.pop("PYTHONPATH", None)
    # multiprocessing's forkserver socket and any tempfile land here, not /tmp.
    base["TMPDIR"] = str(work.parent)
    py = sys.executable
    on = {"PYTHONPATH": f"{shim}:{work}", "PIPEDPEER_SHIM": "1",
          "PIPEDPEER_DAEMON_URL": "", "PIPEDPEER_CLOSURE_NODES": "0"}
    cluster = {"PYTHONPATH": f"{shim}:{work}", "PIPEDPEER_SHIM": "1",
               "PIPEDPEER_DAEMON_URL": "http://127.0.0.1:9",
               "PIPEDPEER_CLOSURE_NODES": "3", "BENCH_PROCS": "8", "BENCH_ITEMS": "16"}
    off = dict(cluster, PIPEDPEER_SHIM="0")
    eager = {"PYTHONPATH": f"{eager_dir}:{work}", "PP_BENCH_SHIM_DIR": str(shim),
             "PP_BENCH_EAGER": ",".join(eager_libs), "PIPEDPEER_SHIM": "1",
             "PIPEDPEER_DAEMON_URL": "", "PIPEDPEER_CLOSURE_NODES": "0"}
    work_py = str(work / "work.py")
    return {
        "plain": ([py, work_py], dict(base, PYTHONPATH=str(work)), None),
        "lazy": ([py, work_py], dict(base, **on), None),
        "eager": ([py, work_py], dict(base, **eager), None),
        "declined_off": ([py, str(work / "pool_idle.py")], dict(base, **off), None),
        "declined_on": ([py, str(work / "pool_idle.py")], dict(base, **cluster), receipt_dir),
    }


def run_once(name, argv, env, receipt_dir, cwd):
    env = dict(env)
    receipt = None
    if receipt_dir is not None:
        receipt = receipt_dir / f"{name}.json"
        receipt.unlink(missing_ok=True)
        env["PIPEDPEER_RECEIPT"] = str(receipt)
    t0 = time.perf_counter()
    p = subprocess.run(argv, env=env, cwd=cwd, capture_output=True, text=True, timeout=300)
    dt = time.perf_counter() - t0
    if p.returncode != 0:
        raise RuntimeError(f"{name}: exit {p.returncode}\n{p.stdout}\n{p.stderr}")
    if receipt is not None:
        try:
            rec = json.loads(receipt.read_text())
            got = rec["dispatched_items"]
            decisions = rec.get("decisions", [])
        except (OSError, ValueError, KeyError) as e:
            raise RuntimeError(f"{name}: no usable receipt at {receipt}: {e}\n{p.stderr}")
        if got != 0:
            raise RuntimeError(f"{name}: receipt shows {got} dispatched items; must decline")
        # The cost model's own decision: measured, priced, under the floor.
        if not any(d.get("op") == "pool.map" and d.get("shipped") is False
                   and "threshold_s" in d for d in decisions):
            raise RuntimeError(f"{name}: receipt has no dispatch-floor decision: {decisions}")
    return dt


def median_ci(xs, seed):
    import numpy as np
    from scipy import stats
    r = stats.bootstrap((np.asarray(xs),), np.median, confidence_level=0.95,
                        n_resamples=10000, method="percentile",
                        rng=np.random.default_rng(seed))
    return [float(r.confidence_interval.low), float(r.confidence_interval.high)]


def ratio_ci(num, den, seed):
    import numpy as np
    from scipy import stats

    def stat(a, b, axis=-1):
        return np.median(a, axis=axis) / np.median(b, axis=axis)
    r = stats.bootstrap((np.asarray(num), np.asarray(den)), stat, confidence_level=0.95,
                        n_resamples=10000, method="percentile", vectorized=True,
                        rng=np.random.default_rng(seed))
    return [float(r.confidence_interval.low), float(r.confidence_interval.high)]


PAIRS = {"startup": ("lazy", "plain"), "declined": ("declined_on", "declined_off"),
         "eager_vs_plain": ("eager", "plain"), "eager_vs_lazy": ("eager", "lazy")}


def summarise(samples, seed):
    out = {}
    for i, (k, xs) in enumerate(sorted(samples.items())):
        out[k] = {"n": len(xs), "median_s": statistics.median(xs),
                  "ci95_s": median_ci(xs, seed + i), "min_s": min(xs), "max_s": max(xs)}
    ratios = {}
    for j, (k, (a, b)) in enumerate(PAIRS.items()):
        ratios[k] = {"num": a, "den": b,
                     "ratio": statistics.median(samples[a]) / statistics.median(samples[b]),
                     "ci95": ratio_ci(samples[a], samples[b], seed + 100 + j)}
    diff = statistics.median(samples["declined_on"]) - statistics.median(samples["declined_off"])
    return out, ratios, diff


def measure(args):
    ref = None if args.worktree else args.ref
    if os.environ.get("PP_BENCH_COMMIT"):
        # a tree staged without its git dir (scripts/campaign/overhead.sh on
        # the GCP submitter) names its commit and shim state in the environment
        commit = os.environ["PP_BENCH_COMMIT"]
        dirty = os.environ.get("PP_BENCH_SHIM_DIRTY") == "1" if ref is None else False
    else:
        commit = git("rev-parse", "--short", ref or "HEAD")
        dirty = bool(git("status", "--porcelain", "--", SHIM_REL)) if ref is None else False
    eager_libs = available(EAGER_LIBS)
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="interception-", dir=cache_root()))
    try:
        stage_shim(tmp, ref)
        shim, work, eager_dir, rec = tmp / "shim", tmp / "work", tmp / "eager", tmp / "receipts"
        for d in (work, eager_dir, rec):
            d.mkdir()
        (work / "work.py").write_text(WORK_PY)
        (work / "workmod.py").write_text(WORKMOD_PY)
        shutil.copy(POOL_IDLE, work / "pool_idle.py")
        (eager_dir / "sitecustomize.py").write_text(EAGER_SITE)
        conds = build_conditions(work, shim, eager_dir, rec, eager_libs)
        rng = random.Random(args.seed)
        samples = {k: [] for k in conds}
        total = args.warmup + args.repeat
        for rnd in range(total):
            order = list(conds)
            rng.shuffle(order)
            for k in order:
                argv, env, rdir = conds[k]
                dt = run_once(k, argv, env, rdir, work)
                if rnd >= args.warmup:
                    samples[k].append(dt)
            print(f"round {rnd + 1}/{total}" + (" (warm-up)" if rnd < args.warmup else ""),
                  file=sys.stderr, flush=True)
    finally:
        shutil.rmtree(tmp)
    stats_, ratios, diff = summarise(samples, args.seed)
    return {
        "date": datetime.datetime.now().astimezone().isoformat(timespec="seconds"),
        "host": {"cpu": cpu_model(), "threads": os.cpu_count(),
                 "kernel": platform.release(), "os": platform.platform(),
                 "python": platform.python_version(), "python_exe": sys.executable},
        "pipedpeer": {"commit": commit,
                      "shim_from": "working tree" if ref is None else f"git {ref}",
                      "shim_dirty": dirty},
        "eager_libs": eager_libs,
        "warmup": args.warmup, "repeat": args.repeat, "seed": args.seed,
        "bootstrap": "percentile, 10000 resamples, scipy.stats.bootstrap",
        "stats": stats_, "ratios": ratios, "declined_extra_s": diff,
        "samples_s": samples,
    }


def s(x):
    return f"{x:.3f}"


def ci(c):
    return f"[{c[0]:.3f}, {c[1]:.3f}]"


def ci_ratio(c):
    return f"[{c[0]:.2f}, {c[1]:.2f}]"


ROWS = [
    ("Start-up, no cluster", "plain", "lazy", "startup"),
    ("Declined 16-item map", "declined_off", "declined_on", "declined"),
    ("Patching at start-up", "plain", "eager", "eager_vs_plain"),
]


def render(res):
    st, ra = res["stats"], res["ratios"]
    h, pp = res["host"], res["pipedpeer"]
    libs = ", ".join(res["eager_libs"]) or "none"
    missing = [m for m in EAGER_LIBS if m not in res["eager_libs"]]
    dirty = " (uncommitted changes)" if pp["shim_dirty"] else ""
    md = [
        "# Interception start-up cost",
        "",
        "Wall time of a whole §python3§ run, taken by the parent with §perf_counter§,",
        "with and without the shim. Each condition ran "
        f"{res['warmup']} discarded warm-up runs, then {res['repeat']} measured runs,",
        "interleaved in a shuffled order per round. Medians carry 95% percentile",
        "bootstrap intervals (10,000 resamples); a ratio is a ratio of medians with a",
        "two-sample bootstrap interval.",
        "",
        f"- **Host:** {h['cpu']}, {h['threads']} threads, {h['os']}.",
        f"- **Python:** {h['python']} (§{h['python_exe']}§).",
        f"- **PipedPeer:** commit §{pp['commit']}§, shim from {pp['shim_from']}{dirty}.",
        f"- **Date:** {res['date']}.",
        f"- **Rerun:** §python3 bench/interception-startup/run.py --repeat {res['repeat']} "
        f"--warmup {res['warmup']}§; raw samples in "
        "§docs/benchmarks/raw/interception-startup.json§.",
        "",
        "| Question | Without (s) | 95% CI | With (s) | 95% CI | Ratio | 95% CI |",
        "|---|---|---|---|---|---|---|",
    ]
    for label, a, b, r in ROWS:
        md.append(f"| {label} | {s(st[a]['median_s'])} | {ci(st[a]['ci95_s'])} | "
                  f"{s(st[b]['median_s'])} | {ci(st[b]['ci95_s'])} | "
                  f"{ra[r]['ratio']:.2f}x | {ci_ratio(ra[r]['ci95'])} |")
    md += [
        "",
        "- Patching at start-up against patching on first import: "
        f"{ra['eager_vs_lazy']['ratio']:.2f}x {ci_ratio(ra['eager_vs_lazy']['ci95'])}.",
        f"- A declined map costs {res['declined_extra_s']:.3f} s more than the same run "
        "with §PIPEDPEER_SHIM=0§ (difference of medians).",
        "",
        "## Conditions",
        "",
        "- **Start-up:** a 200-item §multiprocessing.Pool(2).map§ of a trivial",
        "  function (the job of §scripts/bench-shim-d2.sh§). Without: plain §python3§.",
        "  With: the shim on §PYTHONPATH§, §PIPEDPEER_SHIM=1§, no daemon URL, so the",
        "  map stays local by construction.",
        "- **Declined map:** §docs/benchmarks/workloads/pool_idle.py§, 16 items of",
        "  ~0.1 ms on 8 processes. The shim is told a three-node cluster exists",
        "  (§PIPEDPEER_CLOSURE_NODES=3§, a daemon URL nobody listens on), so it runs",
        "  its measuring head and the dispatch-floor decision. Every run's receipt",
        "  must show §dispatched_items§ 0 and a priced §pool.map§ decision under the",
        "  floor, or the benchmark fails. Without: the same §PYTHONPATH§ with §PIPEDPEER_SHIM=0§.",
        "  This isolates the interpreter-side cost; it leaves out §pipedpeer run§, the",
        "  closure build and the lab worker, which the whole-job figure in",
        "  §RESULTS.md§ R3 includes.",
        "- **Patching at start-up:** the start-up job with a §sitecustomize§ that",
        f"  runs the shim and then imports {libs} when the interpreter starts, which",
        "  fires their deferred patches at once, as the earlier eager design did."
        + (f" Not installed for this interpreter, so not imported: {', '.join(missing)};"
           " the earlier design's 20x also loaded those." if missing else ""),
        "",
    ]
    DOC_MD.write_text("\n".join(md).replace("§", chr(96)))

    def cell(k):
        c = st[k]["ci95_s"]
        return f"{s(st[k]['median_s'])} [{s(c[0])}, {s(c[1])}]"
    tex = [
        "% Generated by bench/interception-startup/run.py from",
        "% docs/benchmarks/raw/interception-startup.json; needs booktabs.",
        f"% {h['cpu']}, Python {h['python']}, pipedpeer {pp['commit']}{dirty}, {res['date']}.",
        "\\begin{tabular}{@{}lccc@{}}",
        "\\toprule",
        " & Without (s) & With (s) & Ratio \\\\",
        "\\midrule",
    ]
    for label, a, b, r in ROWS:
        c = ra[r]["ci95"]
        tex.append(f"{label} & {cell(a)} & {cell(b)} & "
                   f"{ra[r]['ratio']:.2f}$\\times$ [{c[0]:.2f}, {c[1]:.2f}] \\\\")
    tex += [
        "\\bottomrule",
        "\\end{tabular}",
        "",
        "\\smallskip",
        f"\\footnotesize Medians of {res['repeat']} runs after {res['warmup']} warm-up"
        " runs, 95\\% bootstrap intervals in brackets. Patching at start-up imports "
        + ", ".join(res["eager_libs"]) + " when the interpreter starts.",
        "",
    ]
    TEX.write_text("\n".join(tex))


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--repeat", type=int, default=40)
    ap.add_argument("--warmup", type=int, default=5)
    ap.add_argument("--seed", type=int, default=20261209)
    ap.add_argument("--ref", default="HEAD", help="git ref the shim is taken from")
    ap.add_argument("--worktree", action="store_true", help="use the shim in the working tree")
    ap.add_argument("--render", action="store_true",
                    help="only rewrite the outputs from the JSON")
    args = ap.parse_args()
    if args.render:
        res = json.loads(RAW_JSON.read_text())
    else:
        if args.repeat < 30:
            print(f"warning: --repeat {args.repeat} is below 30; intervals will be wide",
                  file=sys.stderr)
        res = measure(args)
        RAW_JSON.write_text(json.dumps(res, indent=1) + "\n")
    render(res)
    print(f"wrote {RAW_JSON.relative_to(ROOT)}, {DOC_MD.relative_to(ROOT)}, "
          f"{TEX.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
