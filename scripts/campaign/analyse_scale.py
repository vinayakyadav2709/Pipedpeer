#!/usr/bin/env python3
"""E24 scale analysis: per (profile, workload, N, system) median and 95% CI.

Input: results/lab/analysis-input/e24.csv (columns E24_COLS, read by name; a
missing column or an unknown system is an error naming it).

Per point (profile, workload, n_peers, system), over the OK runs:
  med, lo, hi     median wall_s and its 95% percentile-bootstrap CI
  STRONG          speedup = plain median / med (plain: the submitter alone,
                  rows of any profile; CI from resampling both), efficiency =
                  speedup / (cores of the set / submitter cores)
  NOOP            throughput = tasks / med (tasks/s, end to end)
  WEAK            per_peer_s = med (each core has the same work at every N)
  COLD            join_s median and CI (from "peers exist" to the run done)
  vs_ray, vs_dask the metric's median over Ray's / Dask's at the same point
A failed run (result_ok=0) is dropped and counted in n_failed; a point with
fewer than MIN_OK runs left is excluded and listed with the reason. Profiles
are never pooled.

Outputs:
  <out>/e24-points.csv, <out>/e24-excluded.csv
  <tex>/scale-summary.tex   macros (\\Scale<Metric><System><Profile><N>) + tables
  <tex>/scale-speedup.pdf   STRONG speedup over N (ideal = cores ratio)
  <tex>/scale-throughput.pdf  NOOP tasks/s over N
  <tex>/scale-join.pdf      COLD join_s over N
"""
import argparse
import csv
import math
import re
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np
from scipy import stats

E24_COLS = ["set", "n_peers", "profile", "workload", "system", "repeat", "wall_s",
            "result_ok", "run_id", "gate_choice", "remote_items", "local_items",
            "join_s", "emulated", "git_commit"]
SYSTEMS = {"plain": "Plain", "pipedpeer": "Auto", "pipedpeer-force": "Force",
           "ray": "Ray", "dask": "Dask"}
WORKLOADS = ("NOOP", "STRONG", "WEAK", "COLD")
MIN_OK = 2
REPO = Path(__file__).resolve().parents[2]
RNG_SEED = 0
N_BOOT = 2000


class InputError(ValueError):
    """e24.csv does not follow its contract."""


def load_e24(path):
    path = Path(path)
    with path.open(newline="") as f:
        rd = csv.DictReader(f)
        header = rd.fieldnames or []
        for c in E24_COLS:
            if c not in header:
                raise InputError(f"{path}: missing column {c}")
        rows = []
        for ln, r in enumerate(rd, start=2):
            ok = r["result_ok"].strip().lower()
            if ok in ("1", "true"):
                r["result_ok"] = True
            elif ok in ("0", "false"):
                r["result_ok"] = False
            else:
                raise InputError(f"{path}:{ln}: result_ok={r['result_ok']!r} is not 1/0")
            if r["system"] not in SYSTEMS:
                raise InputError(f"{path}:{ln}: unknown system {r['system']!r}")
            if r["workload"] not in WORKLOADS:
                raise InputError(f"{path}:{ln}: unknown workload {r['workload']!r}")
            try:
                r["n_peers"] = int(r["n_peers"])
            except ValueError:
                raise InputError(f"{path}:{ln}: n_peers={r['n_peers']!r} is not an integer") from None
            if r["result_ok"]:
                try:
                    r["wall_s"] = float(r["wall_s"])
                except ValueError:
                    raise InputError(f"{path}:{ln}: wall_s={r['wall_s']!r} on an OK run") from None
                js = r["join_s"].strip()
                try:
                    r["join_s"] = float(js) if js else None
                except ValueError:
                    raise InputError(f"{path}:{ln}: join_s={js!r} is not a number") from None
            rows.append(r)
    return rows


def boot_ci(vals):
    a = np.asarray(vals, dtype=float)
    if np.ptp(a) == 0:
        return float(a[0]), float(a[0])
    res = stats.bootstrap((a,), np.median, confidence_level=0.95, n_resamples=N_BOOT,
                          method="percentile", random_state=np.random.default_rng(RNG_SEED))
    return float(res.confidence_interval.low), float(res.confidence_interval.high)


def ratio_ci(num, den):
    """95% percentile CI of median(num) / median(den), both resampled."""
    num, den = np.asarray(num, dtype=float), np.asarray(den, dtype=float)
    if np.ptp(num) == 0 and np.ptp(den) == 0:
        v = float(num[0] / den[0])
        return v, v
    rng = np.random.default_rng(RNG_SEED)
    a = np.median(rng.choice(num, (N_BOOT, num.size)), axis=1)
    b = np.median(rng.choice(den, (N_BOOT, den.size)), axis=1)
    r = a / b
    return float(np.percentile(r, 2.5)), float(np.percentile(r, 97.5))


def analyse(rows, submitter_cores, peer_cores, noop_items):
    """-> (points, excluded): dicts keyed by profile, workload, n_peers, system."""
    groups = defaultdict(list)
    for r in rows:
        groups[(r["profile"], r["workload"], r["n_peers"], r["system"])].append(r)
    plain = [r["wall_s"] for r in rows if r["system"] == "plain" and r["workload"] == "STRONG"
             and r["result_ok"]]
    if not plain:
        print("WARN e24: no OK plain STRONG run: speedup and efficiency left empty", file=sys.stderr)
    plain_med = float(np.median(plain)) if plain else None
    points, excluded = [], []
    for key in sorted(groups, key=lambda k: (k[0] != "lan", k[0], k[1], k[2], k[3])):
        prof, w, n, s = key
        runs = groups[key]
        good = [r for r in runs if r["result_ok"]]
        failed = len(runs) - len(good)
        base = {"profile": prof, "workload": w, "n_peers": n, "system": s}
        reason = None
        if w == "COLD":
            nojoin = [r for r in good if r["join_s"] is None]
            good = [r for r in good if r["join_s"] is not None]
            if nojoin and len(good) < MIN_OK:
                reason = f"{len(good)} OK runs with a join_s < {MIN_OK} ({len(nojoin)} without join_s)"
        if reason is None and len(good) < MIN_OK:
            reason = f"{len(good)} OK runs < {MIN_OK} ({failed} failed: " + \
                " ".join(r["run_id"] for r in runs if not r["result_ok"]) + ")"
        if reason:
            excluded.append({**base, "reason": reason})
            print(f"WARN e24 excluded {prof}/{w}/N={n}/{s}: {reason}", file=sys.stderr)
            continue
        walls = [r["wall_s"] for r in good]
        p = dict(base, n=len(good), n_failed=failed, med=float(np.median(walls)))
        p["lo"], p["hi"] = boot_ci(walls)
        for k in ("speedup", "speedup_lo", "speedup_hi", "efficiency", "throughput",
                  "throughput_lo", "throughput_hi", "per_peer_s", "join_s", "join_lo",
                  "join_hi", "vs_ray", "vs_dask"):
            p[k] = None
        cores = submitter_cores + (n * peer_cores if s != "plain" else 0)
        if w == "STRONG" and plain:
            p["speedup"] = plain_med / p["med"]
            p["speedup_lo"], p["speedup_hi"] = ratio_ci(plain, walls)
            p["efficiency"] = p["speedup"] / (cores / submitter_cores)
        elif w == "NOOP":
            p["throughput"] = noop_items / p["med"]
            p["throughput_lo"], p["throughput_hi"] = noop_items / p["hi"], noop_items / p["lo"]
        elif w == "WEAK":
            p["per_peer_s"] = p["med"]
        elif w == "COLD":
            joins = [r["join_s"] for r in good]
            p["join_s"] = float(np.median(joins))
            p["join_lo"], p["join_hi"] = boot_ci(joins)
        p["_metric"] = p["join_s"] if w == "COLD" else p["med"]
        points.append(p)
    by = {(p["profile"], p["workload"], p["n_peers"], p["system"]): p for p in points}
    for p in points:
        for b in ("ray", "dask"):
            q = by.get((p["profile"], p["workload"], p["n_peers"], b))
            if q and q["_metric"]:
                p[f"vs_{b}"] = p["_metric"] / q["_metric"]
    for p in points:
        del p["_metric"]
    return points, excluded


POINT_COLS = ["profile", "workload", "n_peers", "system", "n", "n_failed", "med", "lo", "hi",
              "speedup", "speedup_lo", "speedup_hi", "efficiency", "throughput", "throughput_lo",
              "throughput_hi", "per_peer_s", "join_s", "join_lo", "join_hi", "vs_ray", "vs_dask"]
EXCLUDED_COLS = ["profile", "workload", "n_peers", "system", "reason"]


def fmt(v):
    if v is None:
        return ""
    if isinstance(v, float):
        return f"{v:.6g}" if math.isfinite(v) else ""
    return str(v)


def write_csv(path, cols, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(cols)
        for r in rows:
            w.writerow([fmt(r.get(c)) for c in cols])


_ONES = ["Zero", "One", "Two", "Three", "Four", "Five", "Six", "Seven", "Eight", "Nine", "Ten",
         "Eleven", "Twelve", "Thirteen", "Fourteen", "Fifteen", "Sixteen", "Seventeen",
         "Eighteen", "Nineteen"]
_TENS = ["", "", "Twenty", "Thirty", "Forty", "Fifty", "Sixty", "Seventy", "Eighty", "Ninety"]


def num_word(n):
    """A TeX-safe macro name part for an N (letters only): 32 -> ThirtyTwo."""
    if n < 20:
        return _ONES[n]
    if n < 100:
        return _TENS[n // 10] + (_ONES[n % 10] if n % 10 else "")
    return "N" + "".join(_ONES[int(c)] for c in str(n))


def _cap(s):
    return "".join(w.capitalize() for w in re.split(r"[^A-Za-z]+", s) if w)


def _tex(s):
    return re.sub(r"([_&%#$])", r"\\\1", str(s))


def _num(v, nd=2):
    return "--" if v is None else f"{v:.{nd}f}"


SYS_ORDER = ["pipedpeer", "pipedpeer-force", "ray", "dask"]


def write_summary_tex(path, points, excluded):
    get = {(p["profile"], p["workload"], p["n_peers"], p["system"]): p for p in points}
    lines = ["% generated by scripts/campaign/analyse_scale.py from e24.csv; do not edit"]
    metric = {"STRONG": [("Speedup", "speedup", 2), ("Efficiency", "efficiency", 2)],
              "NOOP": [("Throughput", "throughput", 0)], "WEAK": [("PerPeer", "per_peer_s", 1)],
              "COLD": [("Join", "join_s", 1)]}
    for p in points:
        for name, k, nd in metric[p["workload"]]:
            if p[k] is not None:
                lines.append(f"\\providecommand{{\\Scale{name}{SYSTEMS[p['system']]}"
                             f"{_cap(p['profile'])}{num_word(p['n_peers'])}}}{{{_num(p[k], nd)}}}")
    plain = [p for p in points if p["system"] == "plain"]
    if plain:
        lines.append(f"\\providecommand{{\\ScalePlainStrong}}{{{_num(plain[0]['med'], 1)}}}")
    ns = sorted({p["n_peers"] for p in points if p["system"] != "plain"})
    if ns:
        lines.append(f"\\providecommand{{\\ScaleMaxN}}{{{ns[-1]}}}")
    lines.append(f"\\providecommand{{\\ScaleExcluded}}{{{len(excluded)}}}")

    def cell(prof, w, n, s, k, nd):
        p = get.get((prof, w, n, s))
        return "--" if p is None or p[k] is None else _num(p[k], nd)

    profiles = sorted({p["profile"] for p in points}, key=lambda x: (x != "lan", x))
    keys = [(prof, n) for prof in profiles for n in ns
            if any(k[0] == prof and k[2] == n for k in get)]
    lines += ["% Table 1: STRONG speedup over plain and WEAK per-peer time (s)",
              "\\begin{tabular}{lrrrrrrrrr}", "\\hline",
              "Profile & $N$ & \\multicolumn{4}{c}{STRONG speedup} & \\multicolumn{4}{c}{WEAK time (s)} \\\\",
              " & & Auto & Force & Ray & Dask & Auto & Force & Ray & Dask \\\\", "\\hline"]
    for prof, n in keys:
        lines.append(" & ".join([_tex(prof), str(n)] +
                                [cell(prof, "STRONG", n, s, "speedup", 2) for s in SYS_ORDER] +
                                [cell(prof, "WEAK", n, s, "per_peer_s", 1) for s in SYS_ORDER]) + " \\\\")
    lines += ["\\hline", "\\end{tabular}", "",
              "% Table 2: NOOP throughput (tasks/s) and COLD join time (s)",
              "\\begin{tabular}{lrrrrrrr}", "\\hline",
              "Profile & $N$ & \\multicolumn{3}{c}{NOOP tasks/s} & \\multicolumn{3}{c}{COLD join (s)} \\\\",
              " & & Force & Ray & Dask & Force & Ray & Dask \\\\", "\\hline"]
    for prof, n in keys:
        lines.append(" & ".join([_tex(prof), str(n)] +
                                [cell(prof, "NOOP", n, s, "throughput", 0) for s in SYS_ORDER[1:]] +
                                [cell(prof, "COLD", n, s, "join_s", 1) for s in SYS_ORDER[1:]]) + " \\\\")
    lines += ["\\hline", "\\end{tabular}", ""]
    path.write_text("\n".join(lines))


LABEL = {"pipedpeer": "Pipedpeer (auto)", "pipedpeer-force": "Pipedpeer (force)",
         "ray": "Ray", "dask": "Dask"}
STYLE = {"lan": "-", "cable": "--"}


def _plt():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    return plt


def _plot(path, points, workload, k, lo, hi, ylabel, ideal=None, logy=False):
    plt = _plt()
    fig, ax = plt.subplots(figsize=(4.2, 3.0))
    for prof in sorted({p["profile"] for p in points}, key=lambda x: (x != "lan", x)):
        for s in SYS_ORDER:
            pts = sorted((p for p in points if p["workload"] == workload and p["system"] == s
                          and p["profile"] == prof and p[k] is not None), key=lambda p: p["n_peers"])
            if not pts:
                continue
            x = [p["n_peers"] for p in pts]
            y = [p[k] for p in pts]
            err = None
            if lo and hi:
                err = [[max(0.0, v - p[lo]) for v, p in zip(y, pts)],
                       [max(0.0, p[hi] - v) for v, p in zip(y, pts)]]
            ax.errorbar(x, y, yerr=err, marker="o", ms=3, capsize=2,
                        ls=STYLE.get(prof, ":"), label=f"{LABEL[s]}, {prof}")
    if ideal:
        xs = sorted({p["n_peers"] for p in points if p["workload"] == workload and p["system"] != "plain"})
        if xs:
            ax.plot(xs, [ideal(n) for n in xs], color="grey", lw=0.8, ls=":", label="ideal")
    ax.set_xscale("log", base=2)
    if logy:
        ax.set_yscale("log")
    ax.set_xlabel("peers $N$")
    ax.set_ylabel(ylabel)
    ax.legend(fontsize=6)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("e24", nargs="?", default=str(REPO / "results/lab/analysis-input/e24.csv"))
    ap.add_argument("--out", default=str(REPO / "results/lab/analysis"))
    ap.add_argument("--tex", default=str(REPO / "docs/paper/ccpe/generated"))
    ap.add_argument("--submitter-cores", type=int, default=4, help="t2d-standard-4 on GCP")
    ap.add_argument("--peer-cores", type=int, default=2, help="t2d-standard-2 on GCP")
    ap.add_argument("--noop-items", type=int, default=10000, help="E24_NOOP_ITEMS of the run")
    a = ap.parse_args(argv)
    points, excluded = analyse(load_e24(a.e24), a.submitter_cores, a.peer_cores, a.noop_items)
    out, tex = Path(a.out), Path(a.tex)
    write_csv(out / "e24-points.csv", POINT_COLS, points)
    write_csv(out / "e24-excluded.csv", EXCLUDED_COLS, excluded)
    tex.mkdir(parents=True, exist_ok=True)
    write_summary_tex(tex / "scale-summary.tex", points, excluded)
    sc, pc = a.submitter_cores, a.peer_cores
    _plot(tex / "scale-speedup.pdf", points, "STRONG", "speedup", "speedup_lo", "speedup_hi",
          "speedup over the submitter alone", ideal=lambda n: (sc + n * pc) / sc)
    _plot(tex / "scale-throughput.pdf", points, "NOOP", "throughput", "throughput_lo",
          "throughput_hi", "tasks/s (NOOP)", logy=True)
    _plot(tex / "scale-join.pdf", points, "COLD", "join_s", "join_lo", "join_hi",
          "cold join to done (s)")
    print(f"e24: {len(points)} points, {len(excluded)} excluded -> {out}, {tex}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
