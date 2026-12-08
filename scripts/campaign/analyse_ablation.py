#!/usr/bin/env python3
"""ABL-1: the dispatch-floor ablation over e23.csv.

The Pool gate keeps a map local when its remaining work is under
PIPEDPEER_POOL_MIN_WORK (0.5 s by default). E23 runs the gate at 0.25x
(pipedpeer-mw025x) and 4x (pipedpeer-mw4x) of that floor beside the default
(pipedpeer) on the points where the floor can bind; each floor is judged
against the same point's plain and force medians with analyse_gate's rule:
correct iff its median <= best + d(best), regret = median / best,
best = min(plain, force), d(x) = 0.05 x + 0.1 s. The gate's cost factor
(x1.3 on the numpy and pandas paths) has no environment setting and is not
ablated.

Outputs:
  <out>/e23-ablation.csv           per point and floor
  <out>/e23-ablation-summary.csv   accuracy (Wilson 95% CI), regret median/max,
                                   distributed share, per layout and floor
  <out>/e23-ablation-excluded.csv  (point, floor) left out, with the reason
  <tex>/gate-ablation.tex          macros \\GateAbl<Metric><Floor><Layout> + table
"""
import argparse
import sys
from collections import defaultdict
from pathlib import Path

import numpy as np

import analyse_gate as ag

FLOORS = {"pipedpeer-mw025x": 0.25, "pipedpeer": 1.0, "pipedpeer-mw4x": 4.0}
assert all(ag.ABLATION[s] == f for s, f in FLOORS.items() if s in ag.ABLATION)
FLOOR_NAME = {0.25: "Quarter", 1.0: "One", 4.0: "Four"}
COLS = list(ag.KEY) + ["floor", "system", "n", "med", "lo", "hi", "plain_med", "force_med",
                       "best", "gate_correct", "tie", "regret", "distributed_share"]
SUMMARY_COLS = ["layout", "floor", "metric", "n", "k", "value", "ci_lo", "ci_hi"]


def analyse(rows):
    """-> (rows per point and floor, excluded); only points with an ablation arm."""
    groups = defaultdict(lambda: defaultdict(list))
    for r in rows:
        groups[tuple(r[k] for k in ag.KEY)][r["system"]].append(r)
    out, excluded = [], []
    for key in sorted(groups):
        arms = groups[key]
        if not any(s in ag.ABLATION for s in arms):
            continue
        base = dict(zip(ag.KEY, key))
        ref = {}
        for s in ("plain", "pipedpeer-force"):
            ok = [r["wall_s"] for r in arms.get(s, []) if r["result_ok"]]
            bad = [r for r in arms.get(s, []) if not r["result_ok"]]
            if bad or len(ok) < ag.MIN_OK:
                ref = None
                excluded.append({**base, "floor": "", "reason": f"{s}: {len(ok)} OK repeats, "
                                 f"{len(bad)} failed; no reference for the point"})
                break
            ref[s] = float(np.median(ok))
        if ref is None:
            continue
        plain, force = ref["plain"], ref["pipedpeer-force"]
        best = min(plain, force)
        for s, floor in sorted(FLOORS.items(), key=lambda x: x[1]):
            runs = arms.get(s, [])
            ok = [r for r in runs if r["result_ok"]]
            if not runs:
                continue
            if len(ok) < len(runs) or len(ok) < ag.MIN_OK:
                excluded.append({**base, "floor": floor, "reason":
                                 f"{s}: {len(ok)} OK repeats of {len(runs)} (need all, >= {ag.MIN_OK})"})
                print(f"WARN ablation excluded {'/'.join(key)} floor {floor}x", file=sys.stderr)
                continue
            walls = [r["wall_s"] for r in ok]
            med = float(np.median(walls))
            lo, hi = ag._boot_ci(walls)
            dist = sum(1 for r in ok if r["gate_choice"] == "distributed")
            out.append({**base, "floor": floor, "system": s, "n": len(ok), "med": med, "lo": lo,
                        "hi": hi, "plain_med": plain, "force_med": force, "best": best,
                        "gate_correct": bool(med <= best + ag.d(best)),
                        "tie": bool(abs(plain - force) <= ag.d(best)),
                        "regret": med / best, "distributed_share": dist / len(ok)})
    return out, excluded


def summarise(points):
    """Per layout and floor, over the points where every floor present is valid."""
    out = []
    by_layout = defaultdict(lambda: defaultdict(dict))
    for p in points:
        by_layout[p["layout"]][tuple(p[k] for k in ag.KEY)][p["floor"]] = p
    for layout in sorted(by_layout):
        pts = by_layout[layout]
        floors = sorted({f for fl in pts.values() for f in fl})
        common = [fl for fl in pts.values() if set(fl) == set(floors)]
        for f in floors:
            sel = [fl[f] for fl in common]
            acc = ag._prop(layout, "all", "accuracy", [p["gate_correct"] for p in sel])
            acc.pop("scope")
            out.append({**acc, "floor": f})
            reg = np.array([p["regret"] for p in sel]) if sel else np.array([np.nan])
            for name, v in (("regret_median", np.median(reg)), ("regret_max", np.max(reg)),
                            ("distributed_share", np.mean([p["distributed_share"] for p in sel])
                             if sel else np.nan)):
                out.append({"layout": layout, "floor": f, "metric": name, "n": len(sel), "k": None,
                            "value": float(v), "ci_lo": None, "ci_hi": None})
    return out


def write_tex(path, summary):
    get = {(s["layout"], s["floor"], s["metric"]): s for s in summary}
    lines = ["% generated by scripts/campaign/analyse_ablation.py from e23.csv; do not edit"]
    rows = []
    for layout in sorted({s["layout"] for s in summary}):
        m = ag._macro(layout)
        for f in sorted({s["floor"] for s in summary if s["layout"] == layout}):
            fn = FLOOR_NAME.get(f, "X")
            a = get[(layout, f, "accuracy")]
            rm = get[(layout, f, "regret_median")]["value"]
            rx = get[(layout, f, "regret_max")]["value"]
            ds = get[(layout, f, "distributed_share")]["value"]
            vals = {"Accuracy": ag._pct(a["value"]), "AccuracyLo": ag._pct(a["ci_lo"]),
                    "AccuracyHi": ag._pct(a["ci_hi"]), "Points": str(a["n"]),
                    "RegretMedian": "--" if np.isnan(rm) else f"{rm:.2f}",
                    "RegretMax": "--" if np.isnan(rx) else f"{rx:.2f}",
                    "Distributed": "--" if np.isnan(ds) else ag._pct(ds)}
            for k, v in vals.items():
                lines.append(f"\\providecommand{{\\GateAbl{k}{fn}{m}}}{{{v}}}")
            rows.append(" & ".join([ag._tex(layout), f"{f:g}$\\times$", str(a["n"]),
                                    f"{vals['Accuracy']} [{vals['AccuracyLo']}, {vals['AccuracyHi']}]",
                                    vals["RegretMedian"], vals["RegretMax"], vals["Distributed"]]) + " \\\\")
    lines += ["\\begin{tabular}{llrlrrr}", "\\hline",
              "Layout & Floor & Points & Gate accuracy [95\\% CI] & Regret med. & Regret max & Distributed \\\\",
              "\\hline"] + rows + ["\\hline", "\\end{tabular}", ""]
    path.write_text("\n".join(lines))


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("e23", nargs="?", default=str(ag.REPO / "results/lab/analysis-input/e23.csv"))
    ap.add_argument("--out", default=str(ag.REPO / "results/lab/analysis"))
    ap.add_argument("--tex", default=str(ag.REPO / "docs/paper/ccpe/generated"))
    a = ap.parse_args(argv)
    points, excluded = analyse(ag.load_e23(a.e23))
    if not points:
        raise ag.InputError(f"{a.e23}: no ablation point ({len(excluded)} excluded)")
    summary = summarise(points)
    out, tex = Path(a.out), Path(a.tex)
    ag.write_csv(out / "e23-ablation.csv", COLS, points)
    ag.write_csv(out / "e23-ablation-summary.csv", SUMMARY_COLS, summary)
    ag.write_csv(out / "e23-ablation-excluded.csv", list(ag.KEY) + ["floor", "reason"], excluded)
    tex.mkdir(parents=True, exist_ok=True)
    write_tex(tex / "gate-ablation.tex", summary)
    print(f"ablation: {len(points)} (point, floor) rows, {len(excluded)} excluded -> {out}, {tex}")


if __name__ == "__main__":
    try:
        main()
    except ag.InputError as e:
        print(f"ERROR {e}", file=sys.stderr)
        sys.exit(2)
