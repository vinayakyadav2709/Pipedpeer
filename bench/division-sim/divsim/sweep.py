"""Latin-hypercube sweep over the parameter space, common random numbers.

Ranges and where they come from (manuscript lines cited in results/summary.md):
- peers 2-8: a small group's machines (brief).
- speed spread 1-8x: quota lab 8:2:1 is 8x; scaling sweep went to 10x.
- environment: warm (0 B), partially warm (each peer warm, partial 1-30%
  of the closure, or cold), cold; closure 200 MB-2 GB (measured closures
  206 MB and 466 MB; 28.6 MB for one added package = 14%).
- links: home 10-100 Mbit/s per peer, uplink 20-100 Mbit/s; LAN 1 Gbit/s.
- interpreter + pool start 0.3-2 s per peer (warm job 0.83 s end to end).
- per-part overhead 0.02-0.1 s (code prior 0.05 s; pool bench +0.07 s).
- local job 1-300 s, items 16-2000, cost CV 0-1, payload 1 KB-4 MB/item.
- rate-estimate error 0-50%; a straggler (2-10x, unknown to the
  estimates) in 30% of configurations (measured tenth-CPU peer).
"""
from __future__ import annotations

import csv
import math
import os
import sys
from concurrent.futures import ProcessPoolExecutor

import numpy as np
from scipy.stats import qmc

from .model import MBIT, Scenario
from .sim import POLICIES, oracle, run

N_CONFIGS = 600
N_SEEDS = 20
LHS_SEED = 20261209
DIMS = ["peers", "spread", "env", "closure", "link", "t_local", "items", "cv",
        "payload", "err", "straggler", "h_mean"]


def lerp_log(u, lo, hi):
    return float(math.exp(math.log(lo) + u * (math.log(hi) - math.log(lo))))


def config(u):
    env = "warm" if u[2] < 0.2 else ("partial" if u[2] < 0.6 else "cold")
    return dict(
        peers=int(2 + min(6, math.floor(u[0] * 7))),
        spread=lerp_log(u[1], 1.0, 8.0),
        env=env,
        closure=lerp_log(u[3], 200e6, 2e9),
        link="home" if u[4] < 0.5 else "lan",
        t_local=lerp_log(u[5], 1.0, 300.0),
        items=int(round(lerp_log(u[6], 16, 2000))),
        cv=float(u[7]),
        payload=lerp_log(u[8], 1e3, 4e6),
        err=0.5 * float(u[9]),
        straggler=(2 + 8 * (u[10] / 0.3)) if u[10] < 0.3 else 0.0,
        h_mean=0.02 + 0.08 * float(u[11]),
    )


def scenario(cfg, cid, seed) -> Scenario:
    rng = np.random.default_rng([cid, seed])
    n = cfg["peers"] + 1
    sp = np.exp(rng.uniform(0, math.log(cfg["spread"]), n))
    lo, hi = rng.choice(n, 2, replace=False)
    sp[lo], sp[hi] = 1.0, cfg["spread"]
    peers = np.arange(1, n)
    missing = np.zeros(n)
    for m in peers:
        state = cfg["env"] if cfg["env"] != "partial" else rng.choice(["warm", "partial", "cold"])
        if state == "cold":
            missing[m] = cfg["closure"] * rng.uniform(0.9, 1.0)
        elif state == "partial":
            missing[m] = cfg["closure"] * rng.uniform(0.01, 0.3)
    if cfg["link"] == "home":
        bw = np.r_[np.inf, np.exp(rng.uniform(math.log(10), math.log(100), n - 1)) * MBIT]
        up = lerp_log(rng.uniform(), 20, 100) * MBIT
    else:
        bw = np.r_[np.inf, np.full(n - 1, 1000 * MBIT)]
        up = 1000 * MBIT
    interp = np.r_[0.0, rng.uniform(0.3, 2.0, n - 1)]
    h = np.r_[0.0, cfg["h_mean"] * rng.uniform(0.5, 1.5, n - 1)]
    e = cfg["err"]
    err = lambda: 1 + e * rng.uniform(-1, 1, n)
    if cfg["cv"] > 0:
        k = 1.0 / cfg["cv"] ** 2
        c = rng.gamma(k, 1.0 / k, cfg["items"])
    else:
        c = np.ones(cfg["items"])
    c *= cfg["t_local"] * sp[0] / c.sum()
    true = sp.copy()
    if cfg["straggler"] > 0:
        true[rng.choice(peers)] /= cfg["straggler"]
    sc = Scenario(speed=true, speed_est=sp * np.maximum(0.1, err()), costs=c,
                  missing=missing, bw=bw, bw_est=bw * np.maximum(0.1, err()),
                  uplink=up, interp=interp, interp_est=interp * np.maximum(0.1, err()),
                  h=h, payload=cfg["payload"], rate_err=e)
    setup = (missing[1:] / np.minimum(bw[1:], up) + interp[1:]).mean()
    sc.tags["setup_ratio"] = float(setup / cfg["t_local"])
    return sc


def one(args):
    cid, seed, cfg = args
    sc = scenario(cfg, cid, seed)
    row = dict(cfg=cid, seed=seed, **cfg, setup_ratio=sc.tags["setup_ratio"])
    for p in POLICIES:
        r = run(p, sc)
        row[p] = r.makespan
        if p == "P6":
            row["P6_peers_used"] = len([m for m in r.used if m])
    row["oracle"] = oracle(sc)
    return row


def main(out, n_configs=N_CONFIGS, n_seeds=N_SEEDS):
    u = qmc.LatinHypercube(d=len(DIMS), seed=LHS_SEED).random(n_configs)
    jobs = [(cid, s, config(u[cid])) for cid in range(n_configs) for s in range(n_seeds)]
    rows = []
    with ProcessPoolExecutor(max_workers=max(1, (os.cpu_count() or 2) - 2)) as ex:
        for i, row in enumerate(ex.map(one, jobs, chunksize=20)):
            rows.append(row)
            if i % 2000 == 0:
                print(f"{i}/{len(jobs)}", flush=True)
    with open(out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    print(f"wrote {len(rows)} rows to {out}", flush=True)


if __name__ == "__main__":
    a = sys.argv[1:]
    main(a[0], *(int(x) for x in a[1:]))
