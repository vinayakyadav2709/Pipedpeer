"""Apply the pre-registered decision rule to a sweep CSV and write the summary.

Rule (fixed in the step brief before the sweep ran):
  regime  := config-level setup ratio (mean peer setup / local job time)
             in [0.1, 3] and environments cold or partially warm.
  ratio_c := mean_seeds(P6) / min over {P3, P4, P5} of mean_seeds(policy).
  GO      := median(ratio_c) <= 0.90 over the regime AND the bootstrap 95%
             CI of that median lies below 1.0 AND ratio_c < 1 on >= 60% of
             regime configurations. Otherwise NO-GO.
"""
from __future__ import annotations

import csv
import math
import sys
from collections import defaultdict

import numpy as np

POL = ["P0", "P1", "P2", "P3", "P4", "P5", "P6", "P6S"]
BASE = ["P3", "P4", "P5"]
BINS = [(0, 0.1), (0.1, 0.3), (0.3, 1), (1, 3), (3, math.inf)]
BOOT = 10000


def load(path):
    rows = list(csv.DictReader(open(path)))
    by = defaultdict(list)
    for r in rows:
        by[int(r["cfg"])].append(r)
    cfgs = []
    for cid, rs in sorted(by.items()):
        c = dict(cfg=cid, env=rs[0]["env"], link=rs[0]["link"],
                 spread=float(rs[0]["spread"]), peers=int(rs[0]["peers"]),
                 t_local=float(rs[0]["t_local"]), straggler=float(rs[0]["straggler"]),
                 err=float(rs[0]["err"]), items=int(rs[0]["items"]),
                 setup_ratio=float(np.mean([float(r["setup_ratio"]) for r in rs])),
                 n=len(rs))
        for p in POL + ["oracle"]:
            v = np.array([float(r[p]) for r in rs])
            c[p] = float(v.mean())
            c[p + "_all"] = v
        best = min(BASE, key=lambda p: c[p])
        c["best_base"] = best
        c["ratio"] = c["P6"] / c[best]
        c["ratio_s"] = c["P6S"] / c[best]
        c["regime"] = 0.1 <= c["setup_ratio"] <= 3 and c["env"] in ("cold", "partial")
        cfgs.append(c)
    return rows, cfgs


def boot_median(x, rng):
    idx = rng.integers(0, len(x), (BOOT, len(x)))
    med = np.median(x[idx], axis=1)
    return np.percentile(med, [2.5, 97.5])


def bin_name(lo, hi):
    return f"[{lo}, {hi})" if math.isfinite(hi) else f">= {lo}"


def main(path, outdir):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    rows, cfgs = load(path)
    rng = np.random.default_rng(1)
    reg = [c for c in cfgs if c["regime"]]
    x = np.array([c["ratio"] for c in reg])
    med = float(np.median(x)) if len(x) else math.nan
    lo, hi = boot_median(x, rng) if len(x) else (math.nan, math.nan)
    win = float(np.mean(x < 1)) if len(x) else math.nan
    go = len(x) > 0 and med <= 0.90 and hi < 1.0 and win >= 0.60
    # per-seed paired ratio (information only)
    seedr = np.concatenate([c["P6_all"] / c[c["best_base"] + "_all"] for c in reg]) if reg else np.array([])

    # regret against local, all configurations and seeds
    p6 = np.array([float(r["P6"]) for r in rows])
    p0 = np.array([float(r["P0"]) for r in rows])
    tl = np.array([float(r["t_local"]) for r in rows])
    d = 0.05 * tl + 0.1
    worst = int(np.argmax(p6 / p0))
    over = p6 - p0
    n_over_d = int(np.sum(over > d))

    # per-regime winners
    lines = []
    for env in ("warm", "partial", "cold"):
        for link in ("home", "lan"):
            for blo, bhi in BINS:
                cs = [c for c in cfgs if c["env"] == env and c["link"] == link
                      and blo <= c["setup_ratio"] < bhi]
                if not cs:
                    continue
                regret = {p: float(np.median([c[p] / c["oracle"] for c in cs])) for p in POL}
                best_all = min(POL, key=lambda p: regret[p])
                best_base = min(BASE, key=lambda p: regret[p])
                r6 = float(np.median([c["ratio"] for c in cs]))
                w6 = float(np.mean([c["ratio"] < 1 for c in cs]))
                lines.append(f"| {env} | {link} | {bin_name(blo, bhi)} | {len(cs)} | {best_all} ({regret[best_all]:.3f}) | "
                             f"{best_base} ({regret[best_base]:.3f}) | {regret['P6']:.3f} | {r6:.3f} | {w6:.0%} |")

    with open(f"{outdir}/per_config.csv", "w", newline="") as f:
        keys = ["cfg", "env", "link", "peers", "spread", "t_local", "items", "err",
                "straggler", "setup_ratio", "regime", "best_base", "ratio"] + POL + ["oracle"]
        w = csv.writer(f)
        w.writerow(keys)
        for c in cfgs:
            w.writerow([c[k] for k in keys])

    # figures
    fig, ax = plt.subplots(figsize=(6, 3.5))
    ax.hist(x, bins=40, color="#4477aa")
    ax.axvline(1.0, color="k", lw=1)
    ax.axvline(0.9, color="#cc3311", ls="--", lw=1, label="GO threshold 0.90")
    ax.axvline(med, color="#228833", lw=2, label=f"median {med:.3f}")
    ax.set_xlabel("P6 / best of {P3, P4, P5} (mean makespan per configuration)")
    ax.set_ylabel("configurations in regime")
    ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(f"{outdir}/fig1_paired_ratio.png", dpi=150)

    fig, ax = plt.subplots(figsize=(6.5, 4))
    sr = np.array([c["setup_ratio"] for c in cfgs])
    spd = np.array([c["spread"] for c in cfgs])
    rr = np.array([c["ratio"] for c in cfgs])
    mk = {"warm": "o", "partial": "s", "cold": "^"}
    for env, m in mk.items():
        sel = np.array([c["env"] == env for c in cfgs])
        sc = ax.scatter(sr[sel], spd[sel], c=np.log2(rr[sel]), cmap="RdBu_r", vmin=-0.5, vmax=0.5,
                        marker=m, s=18, edgecolors="none", label=env)
    ax.set_xscale("log")
    ax.axvspan(0.1, 3, color="0.9", zorder=-1)
    ax.set_xlabel("setup ratio (mean peer setup / local job time)")
    ax.set_ylabel("speed spread (max / min)")
    cb = fig.colorbar(sc, ax=ax)
    cb.set_label("log2(P6 / best baseline); blue = P6 wins")
    ax.legend(fontsize=7, loc="upper left")
    fig.tight_layout()
    fig.savefig(f"{outdir}/fig2_win_map.png", dpi=150)

    fig, ax = plt.subplots(figsize=(7, 3.5))
    data = [[c[p] / c["oracle"] for c in reg] for p in POL]
    ax.boxplot(data, tick_labels=POL, showfliers=False)
    ax.set_yscale("log")
    ax.set_ylabel("mean makespan / oracle (regime)")
    fig.tight_layout()
    fig.savefig(f"{outdir}/fig3_regret_by_policy.png", dpi=150)

    xs = np.array([c["ratio_s"] for c in reg])
    sens = dict(median=float(np.median(xs)), ci=[float(v) for v in boot_median(xs, rng)],
                win=float(np.mean(xs < 1)))
    p6s = np.array([float(r["P6S"]) for r in rows])
    sens["worst_ratio_vs_P0"] = float((p6s / p0).max())
    sens["n_over_d"] = int(np.sum(p6s - p0 > d))
    regret = []
    for p in ["P2", "P4", "P5", "P6", "P6S"]:
        v = np.array([float(r[p]) for r in rows])
        q = v / p0
        regret.append((p, float(np.median(q)), float(np.percentile(q, 99)), float(q.max()),
                       int(np.sum(v - p0 > d))))
    res = dict(sens_P6S=sens, n_rows=len(rows), n_cfgs=len(cfgs), n_regime=len(reg), median=med,
               ci=(float(lo), float(hi)), win=win, go=go,
               seed_median=float(np.median(seedr)) if len(seedr) else math.nan,
               worst_ratio=float(p6[worst] / p0[worst]), worst_row=rows[worst],
               max_over_s=float(over.max()), n_over_d=n_over_d, table=lines,
               base_counts={p: sum(c["best_base"] == p for c in reg) for p in BASE})
    from .report import render
    with open(f"{outdir}/summary.md", "w") as f:
        f.write(render(res, regret))
    return res


if __name__ == "__main__":
    import json
    r = main(sys.argv[1], sys.argv[2])
    r.pop("worst_row")
    print(json.dumps(r, indent=1, default=str))
