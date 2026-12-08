"""analyse_gate.py -- E23 gate-accuracy analysis.

Input: results/lab/analysis-input/e23.csv (columns E23_COLS, every one required;
load idle|busy is optional: a file written before it has every row idle).
Outputs:
  <out>/e23-points.csv    per (layout, set, profile, workload): median and 95%
                          bootstrap CI per arm, best_static, gate_correct, tie,
                          regret, ray_slower, dask_slower, raypool_slower, auto_slower
  <out>/e23-summary.csv   per layout: accuracy (Wilson 95% CI) overall, per set and
                          per profile; regret median/p90/max; fraction of points
                          where each arm is slower than plain (Wilson 95% CI)
  <out>/e23-excluded.csv  points left out and why
  <tex>/gate-summary.tex  macros + a summary table for the paper
  <tex>/gate-points.tex   per-point longtable (needs \\usepackage{longtable})
  <tex>/gate-regret-cdf.pdf  ECDF of arm wall / plain wall (auto, ray, dask, ray-pool)
  <tex>/gate-map.pdf      correct / wrong / tie over grain x local size (GT points),
                          one panel per profile, one row per layout and set

Definitions (fixed before the run):
  d(x) = 0.05 x + 0.1 s;  best = min(plain, force)
  gate_correct iff auto <= best + d(best);  tie iff |plain - force| <= d(min)
  regret = auto / best;  X_slower iff X > plain + d(plain)
A point with any run result_ok=0, a missing gate arm (plain, pipedpeer,
pipedpeer-force) or any arm with fewer than 3 OK repeats is excluded and listed.
Layouts are never pooled.

Decision conditions (FEAT-H). A point is (layout, set, profile, load, workload).
  first-run  the pipedpeer-first arm (decision state cleared before each run)
             is judged against its point's own plain/force: first_correct,
             first_regret. A first arm with a failed run or < 3 OK repeats
             leaves those fields empty (logged); the point stays.
  scopes     "all", set=* and profile=* hold the base points (load idle, a
             steady profile). The condition scopes compare like with like:
             state=warm / state=first over the points that have a first arm;
             link=unsteady and link=steady over the (layout, set, workload)
             measured on the unsteady profile; load=busy and load=idle over the
             (layout, set, profile, workload) measured busy.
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

E23_COLS = ["set", "profile", "layout", "workload", "system", "repeat", "wall_s",
            "result_ok", "run_id", "gate_choice", "remote_items", "local_items",
            "plan_pred_s", "plan_alone_s", "emulated", "git_commit"]

GATE_ARMS = ("plain", "pipedpeer", "pipedpeer-force")
ARMS = {"plain": "plain", "pipedpeer": "auto", "pipedpeer-force": "force",
        "ray": "ray", "dask": "dask", "ray-pool": "raypool"}
FIRST = "pipedpeer-first"
UNSTEADY = "unsteady"
SLOWER_ARMS = ("pipedpeer", "ray", "dask", "ray-pool")
# The dispatch-floor ablation (ABL-1): PIPEDPEER_POOL_MIN_WORK at a multiple of
# its default. analyse_ablation.py reads these rows; this analysis skips them.
ABLATION = {"pipedpeer-mw025x": 0.25, "pipedpeer-mw4x": 4.0}
MIN_OK = 3
KEY = ("layout", "set", "profile", "load", "workload")
REPO = Path(__file__).resolve().parents[2]


class InputError(ValueError):
    """e23.csv does not follow its contract."""


def d(x):
    return 0.05 * x + 0.1


def load_e23(path):
    path = Path(path)
    with path.open(newline="") as f:
        rd = csv.DictReader(f)
        header = rd.fieldnames or []
        for c in E23_COLS:
            if c not in header:
                raise InputError(f"{path}: missing column {c}")
        if "load" not in header:
            print(f"INFO {path}: no load column (written before the busy condition): every row idle",
                  file=sys.stderr)
        rows = []
        for ln, r in enumerate(rd, start=2):
            load = (r.get("load") or "").strip() or "idle"
            if load not in ("idle", "busy"):
                raise InputError(f"{path}:{ln}: load={load!r} is not idle/busy")
            r["load"] = load
            ok = r["result_ok"].strip().lower()
            if ok in ("1", "true"):
                r["result_ok"] = True
            elif ok in ("0", "false"):
                r["result_ok"] = False
            else:
                raise InputError(f"{path}:{ln}: result_ok={r['result_ok']!r} is not 1/0")
            if r["system"] not in ARMS and r["system"] not in ABLATION and r["system"] != FIRST:
                raise InputError(f"{path}:{ln}: unknown system {r['system']!r}")
            if r["result_ok"]:
                try:
                    r["wall_s"] = float(r["wall_s"])
                except ValueError:
                    raise InputError(f"{path}:{ln}: wall_s={r['wall_s']!r} on an OK run") from None
            rows.append(r)
    return rows


def _boot_ci(vals):
    a = np.asarray(vals, dtype=float)
    if np.ptp(a) == 0:
        return float(a[0]), float(a[0])
    res = stats.bootstrap((a,), np.median, confidence_level=0.95, n_resamples=2000,
                          method="percentile", random_state=np.random.default_rng(0))
    return float(res.confidence_interval.low), float(res.confidence_interval.high)


def _slower(x, plain):
    return None if x is None else bool(x > plain + d(plain))


def analyse_points(rows):
    """-> (points, excluded); each a list of dicts keyed by KEY plus results."""
    groups = defaultdict(lambda: defaultdict(list))
    for r in rows:
        if r["system"] in ABLATION:
            continue
        groups[tuple(r[k] for k in KEY)][r["system"]].append(r)
    points, excluded = [], []
    for key in sorted(groups):
        arms = groups[key]
        base = dict(zip(KEY, key))
        reasons = []
        for s in sorted(arms):
            if s == FIRST:
                continue
            bad = [r["run_id"] for r in arms[s] if not r["result_ok"]]
            if bad:
                reasons.append(f"{s}: result_ok=0 in {len(bad)} run(s) ({' '.join(bad)})")
        for s in GATE_ARMS:
            if s not in arms:
                reasons.append(f"{s}: arm missing")
        for s in sorted(arms):
            n_ok = sum(1 for r in arms[s] if r["result_ok"])
            if s != FIRST and n_ok < MIN_OK:
                reasons.append(f"{s}: {n_ok} OK repeats < {MIN_OK}")
        if reasons:
            excluded.append({**base, "reason": "; ".join(reasons)})
            print(f"WARN e23 excluded {'/'.join(key)}: {'; '.join(reasons)}", file=sys.stderr)
            continue
        p = dict(base)
        med = {}
        for s, tag in ARMS.items():
            if s not in arms:
                continue
            walls = [r["wall_s"] for r in arms[s]]
            med[s] = float(np.median(walls))
            lo, hi = _boot_ci(walls)
            p[f"{tag}_med"], p[f"{tag}_lo"], p[f"{tag}_hi"], p[f"{tag}_n"] = med[s], lo, hi, len(walls)
        plain, force, auto = med["plain"], med["pipedpeer-force"], med["pipedpeer"]
        best = min(plain, force)
        p["best_static"] = "plain" if plain <= force else "force"
        p["gate_correct"] = bool(auto <= best + d(best))
        p["tie"] = bool(abs(plain - force) <= d(best))
        p["regret"] = auto / best
        p["auto_slower"] = _slower(auto, plain)
        p["ray_slower"] = _slower(med.get("ray"), plain)
        p["dask_slower"] = _slower(med.get("dask"), plain)
        p["raypool_slower"] = _slower(med.get("ray-pool"), plain)
        choices = sorted({r["gate_choice"] for r in arms["pipedpeer"] if r["gate_choice"]})
        p["auto_choice"] = "+".join(choices)
        _first(p, arms.get(FIRST), best, plain, key)
        points.append(p)
    return points, excluded


def _first(p, runs, best, plain, key):
    """The first-run arm's fields on point p, or none (logged) when unusable."""
    if not runs:
        return
    bad = [r["run_id"] for r in runs if not r["result_ok"]]
    n_ok = len(runs) - len(bad)
    if bad or n_ok < MIN_OK:
        why = f"result_ok=0 in {' '.join(bad)}" if bad else f"{n_ok} OK repeats < {MIN_OK}"
        print(f"WARN e23 {'/'.join(key)}: {FIRST} left out ({why}); the point stays", file=sys.stderr)
        return
    walls = [r["wall_s"] for r in runs]
    med = float(np.median(walls))
    lo, hi = _boot_ci(walls)
    p["first_med"], p["first_lo"], p["first_hi"], p["first_n"] = med, lo, hi, len(walls)
    p["first_correct"] = bool(med <= best + d(best))
    p["first_regret"] = med / best
    p["first_slower"] = _slower(med, plain)
    choices = sorted({r["gate_choice"] for r in runs if r["gate_choice"]})
    p["first_choice"] = "+".join(choices)


def wilson(k, n):
    if n == 0:
        return None, None
    ci = stats.binomtest(k, n).proportion_ci(confidence_level=0.95, method="wilson")
    return float(ci.low), float(ci.high)


def _prop(layout, scope, metric, flags):
    flags = [f for f in flags if f is not None]
    n, k = len(flags), sum(1 for f in flags if f)
    lo, hi = wilson(k, n)
    return {"layout": layout, "scope": scope, "metric": metric, "n": n, "k": k,
            "value": (k / n if n else None), "ci_lo": lo, "ci_hi": hi}


def _is_base(p):
    return p["load"] == "idle" and p["profile"] != UNSTEADY


def _as_first(p):
    """p seen through its first-run arm: the auto fields replaced by first_*."""
    return {**p, "gate_correct": p["first_correct"], "regret": p["first_regret"],
            "auto_slower": p["first_slower"]}


def condition_scopes(pts):
    """[(scope, points)] for the FEAT-H conditions, each compared like with like."""
    out = []
    firsts = [p for p in pts if p.get("first_correct") is not None]
    if firsts:
        out += [("state=warm", firsts), ("state=first", [_as_first(p) for p in firsts])]
    uns = [p for p in pts if p["profile"] == UNSTEADY and p["load"] == "idle"]
    if uns:
        twins = {(p["set"], p["workload"]) for p in uns}
        out += [("link=steady", [p for p in pts if _is_base(p) and (p["set"], p["workload"]) in twins]),
                ("link=unsteady", uns)]
    busy = [p for p in pts if p["load"] == "busy"]
    if busy:
        twins = {(p["set"], p["profile"], p["workload"]) for p in busy}
        out += [("load=idle", [p for p in pts if p["load"] == "idle"
                               and (p["set"], p["profile"], p["workload"]) in twins]),
                ("load=busy", busy)]
    return [(s, sp) for s, sp in out if sp]


def summarise(points):
    out = []
    by_layout = defaultdict(list)
    for p in points:
        by_layout[p["layout"]].append(p)
    for layout in sorted(by_layout):
        pts = by_layout[layout]
        base = [p for p in pts if _is_base(p)]
        scopes = [("all", base)] if base else []
        for field in ("set", "profile"):
            for v in sorted({p[field] for p in base}):
                scopes.append((f"{field}={v}", [p for p in base if p[field] == v]))
        scopes += condition_scopes(pts)
        for scope, sp in scopes:
            out.append(_prop(layout, scope, "accuracy", [p["gate_correct"] for p in sp]))
            reg = np.array([p["regret"] for p in sp])
            for name, v in (("regret_median", np.median(reg)),
                            ("regret_p90", np.percentile(reg, 90)), ("regret_max", reg.max())):
                out.append({"layout": layout, "scope": scope, "metric": name, "n": len(sp),
                            "k": None, "value": float(v), "ci_lo": None, "ci_hi": None})
            for s in SLOWER_ARMS:
                tag = ARMS[s]
                out.append(_prop(layout, scope, f"{tag}_slower_than_plain",
                                 [p[f"{tag}_slower"] for p in sp]))
    return out


def fmt(v):
    if v is None:
        return ""
    if v is True:
        return "1"
    if v is False:
        return "0"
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


POINT_COLS = list(KEY) + [f"{t}_{x}" for t in ARMS.values() for x in ("med", "lo", "hi", "n")] + \
    ["best_static", "gate_correct", "tie", "regret", "auto_choice", "auto_slower",
     "ray_slower", "dask_slower", "raypool_slower",
     "first_med", "first_lo", "first_hi", "first_n", "first_correct", "first_regret", "first_choice",
     "first_slower"]
SUMMARY_COLS = ["layout", "scope", "metric", "n", "k", "value", "ci_lo", "ci_hi"]


def _tex(s):
    return re.sub(r"([_&%#$])", r"\\\1", str(s))


def _macro(layout):
    return "".join(w.capitalize() for w in re.split(r"[^A-Za-z]+", layout) if w)


def _pct(v):
    return "--" if v is None else f"{100 * v:.0f}\\%"


def write_summary_tex(path, summary):
    get = {(s["layout"], s["scope"], s["metric"]): s for s in summary}
    lines = ["% generated by scripts/campaign/analyse_gate.py from e23.csv; do not edit"]
    rows = []
    for layout in sorted({s["layout"] for s in summary}):
        m = _macro(layout)
        for scope in sorted({s["scope"] for s in summary if s["layout"] == layout}):
            if scope.split("=")[0] in ("state", "link", "load"):
                a, r = get[(layout, scope, "accuracy")], get[(layout, scope, "regret_median")]
                c = _macro(scope)
                lines.append(f"\\providecommand{{\\GateAcc{c}{m}}}{{{_pct(a['value'])}}}")
                lines.append(f"\\providecommand{{\\GateAcc{c}N{m}}}{{{a['n']}}}")
                lines.append(f"\\providecommand{{\\GateRegretMed{c}{m}}}{{{r['value']:.2f}}}")
        if (layout, "all", "accuracy") not in get:
            print(f"WARN gate-summary: layout {layout} has no base (idle, steady) point; no headline macros",
                  file=sys.stderr)
        acc = get.get((layout, "all", "accuracy"))
        vals = {} if acc is None else {
            "Accuracy": _pct(acc["value"]), "AccuracyLo": _pct(acc["ci_lo"]),
            "AccuracyHi": _pct(acc["ci_hi"]), "Points": str(acc["n"]),
            "Correct": str(acc["k"]),
            "RegretMedian": f"{get[(layout, 'all', 'regret_median')]['value']:.2f}",
            "RegretPninety": f"{get[(layout, 'all', 'regret_p90')]['value']:.2f}",
            "RegretMax": f"{get[(layout, 'all', 'regret_max')]['value']:.2f}",
        }
        for s in SLOWER_ARMS if acc is not None else ():
            t = get[(layout, "all", f"{ARMS[s]}_slower_than_plain")]
            name = {"auto": "Auto", "ray": "Ray", "dask": "Dask", "raypool": "RayPool"}[ARMS[s]]
            vals[f"{name}Slower"] = _pct(t["value"])
            vals[f"{name}SlowerN"] = str(t["n"])
        for k, v in vals.items():
            lines.append(f"\\providecommand{{\\Gate{k}{m}}}{{{v}}}")
        for scope in sorted({s["scope"] for s in summary if s["layout"] == layout},
                            key=lambda x: (x != "all", x)):
            a = get[(layout, scope, "accuracy")]
            sl = [get[(layout, scope, f"{ARMS[s]}_slower_than_plain")] for s in SLOWER_ARMS]
            rows.append(" & ".join([_tex(layout), _tex(scope), str(a["n"]),
                                    f"{_pct(a['value'])} [{_pct(a['ci_lo'])}, {_pct(a['ci_hi'])}]",
                                    f"{get[(layout, scope, 'regret_median')]['value']:.2f}",
                                    f"{get[(layout, scope, 'regret_max')]['value']:.2f}"]
                                   + [_pct(x["value"]) for x in sl]) + " \\\\")
    lines += ["\\begin{tabular}{llrlrrrrrr}", "\\hline",
              "Layout & Scope & Points & Gate accuracy [95\\% CI] & Regret med. & Regret max "
              "& Auto slower & Ray slower & Dask slower & Ray Pool slower \\\\", "\\hline"]
    lines += rows + ["\\hline", "\\end{tabular}", ""]
    path.write_text("\n".join(lines))


def write_points_tex(path, points):
    head = ("Layout & Set & Profile & Load & Workload & Plain & Force & Auto & First & Ray & Dask & Best & Gate \\\\")
    lines = ["% generated by scripts/campaign/analyse_gate.py from e23.csv; needs longtable",
             "\\begin{longtable}{lllllrrrrrrll}", "\\hline", head, "\\hline", "\\endhead"]
    for p in points:
        cell = lambda t: "--" if p.get(f"{t}_med") is None else f"{p[t + '_med']:.2f}"
        verdict = ("correct" if p["gate_correct"] else "wrong") + (" (tie)" if p["tie"] else "")
        lines.append(" & ".join([_tex(p[k]) for k in KEY] +
                                [cell(t) for t in ("plain", "force", "auto", "first", "ray", "dask")] +
                                [p["best_static"], verdict]) + " \\\\")
    lines += ["\\hline", "\\end{longtable}", ""]
    path.write_text("\n".join(lines))


def _plt():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    return plt


def plot_regret_cdf(path, points):
    """Base points only (load idle, steady profile): the conditions have their scopes."""
    points = [p for p in points if _is_base(p)]
    plt = _plt()
    layouts = sorted({p["layout"] for p in points})
    fig, axes = plt.subplots(1, len(layouts), figsize=(4.2 * len(layouts), 3.2),
                             squeeze=False, sharey=True)
    for ax, layout in zip(axes[0], layouts):
        pts = [p for p in points if p["layout"] == layout]
        for tag, label in (("auto", "PipedPeer (auto)"), ("ray", "Ray"),
                           ("dask", "Dask"), ("raypool", "Ray Pool")):
            r = np.sort([p[f"{tag}_med"] / p["plain_med"] for p in pts
                         if p.get(f"{tag}_med") is not None])
            if len(r):
                ax.step(r, np.arange(1, len(r) + 1) / len(r), where="post", label=label)
        ax.axvline(1.0, color="grey", lw=0.8, ls="--")
        ax.set_xscale("log")
        ax.set_xlabel("wall time / plain local")
        ax.set_title(layout)
    axes[0][0].set_ylabel("fraction of points")
    axes[0][0].legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


GT = re.compile(r"^GT(\d+)_(\d+)$")


def plot_gate_map(path, points):
    """Idle points only; the unsteady profile is a panel of its own."""
    points = [p for p in points if p["load"] == "idle"]
    plt = _plt()
    gt = []
    for p in points:
        m = GT.match(p["workload"])
        if m:
            gt.append((int(m.group(1)), int(m.group(2)), p))
    skipped = sorted({p["workload"] for p in points if not GT.match(p["workload"])})
    if skipped:
        print(f"INFO gate-map: non-GT workloads not on the map: {' '.join(skipped)}", file=sys.stderr)
    rows = sorted({(p["layout"], p["set"]) for _, _, p in gt}) or [("none", "none")]
    profiles = sorted({p["profile"] for _, _, p in gt}) or ["none"]
    grains = sorted({g for g, _, _ in gt})
    sizes = sorted({s for _, s, _ in gt})
    fig, axes = plt.subplots(len(rows), len(profiles), figsize=(3 * len(profiles), 2.6 * len(rows)),
                             squeeze=False)
    style = {"correct": ("o", "tab:green"), "wrong": ("x", "tab:red"), "tie": ("s", "tab:grey")}
    for i, rk in enumerate(rows):
        for j, prof in enumerate(profiles):
            ax = axes[i][j]
            seen = set()
            for g, s, p in gt:
                if (p["layout"], p["set"]) != rk or p["profile"] != prof:
                    continue
                kind = "wrong" if not p["gate_correct"] else ("tie" if p["tie"] else "correct")
                mk, col = style[kind]
                ax.scatter(grains.index(g), sizes.index(s), marker=mk, color=col, s=60,
                           label=None if kind in seen else kind)
                seen.add(kind)
            ax.set_xticks(range(len(grains)), [str(g) for g in grains])
            ax.set_yticks(range(len(sizes)), [str(s) for s in sizes])
            ax.set_xlim(-0.5, len(grains) - 0.5)
            ax.set_ylim(-0.5, len(sizes) - 0.5)
            ax.set_title(f"{rk[0]}/{rk[1]} {prof}", fontsize=9)
            if i == len(rows) - 1:
                ax.set_xlabel("grain (ms)")
            if j == 0:
                ax.set_ylabel("local time (s)")
            if seen:
                ax.legend(fontsize=7, loc="upper left")
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("e23", nargs="?", default=str(REPO / "results/lab/analysis-input/e23.csv"))
    ap.add_argument("--out", default=str(REPO / "results/lab/analysis"))
    ap.add_argument("--tex", default=str(REPO / "docs/paper/ccpe/generated"))
    a = ap.parse_args(argv)
    rows = load_e23(a.e23)
    points, excluded = analyse_points(rows)
    if not points:
        raise InputError(f"{a.e23}: no usable point ({len(excluded)} excluded)")
    summary = summarise(points)
    out, tex = Path(a.out), Path(a.tex)
    write_csv(out / "e23-points.csv", POINT_COLS, points)
    write_csv(out / "e23-summary.csv", SUMMARY_COLS, summary)
    write_csv(out / "e23-excluded.csv", list(KEY) + ["reason"], excluded)
    tex.mkdir(parents=True, exist_ok=True)
    write_summary_tex(tex / "gate-summary.tex", summary)
    write_points_tex(tex / "gate-points.tex", points)
    plot_regret_cdf(tex / "gate-regret-cdf.pdf", points)
    plot_gate_map(tex / "gate-map.pdf", points)
    print(f"e23: {len(points)} points, {len(excluded)} excluded -> {out}, {tex}")


if __name__ == "__main__":
    try:
        main()
    except InputError as e:
        print(f"ERROR {e}", file=sys.stderr)
        sys.exit(2)
