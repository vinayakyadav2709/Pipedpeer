"""Scenarios that copy measured lab runs, for model validation.

8:2:1 quota lab (scripts/bench-split.sh at 8c9284c): 48 equal items, the
submitter held to Pool(1) and forced to distribute (it computes nothing),
three peers under 8, 2 and 1 CPU cgroup quotas on one 16-core host. Each peer
spawns a pool of 16 workers (the host's advertised core count) inside its
quota, so its start-up is FIXED_REMOTE + SPAWN_CPU_S / quota. The two
start-up constants are calibrated on the two medians of that lab (headcount
3.61 s, throughput 2.87 s); local time 2.3 s is the paper's derived value.
P2 knows only what the code learns per part (elapsed - compute): the spawn
term plus the part overhead, not the fixed remote cost.
"""
from __future__ import annotations

import numpy as np

from . import model

LOCAL_S = 2.3
PART_OVERHEAD = 0.05
FIXED_REMOTE = 2.39   # calibrated, s (see validate.py)
SPAWN_CPU_S = 0.40    # calibrated, CPU-s to start 16 pool workers


def lab821(fixed=FIXED_REMOTE, spawn=SPAWN_CPU_S):
    q = np.array([1.0, 8.0, 2.0, 1.0])
    interp = np.r_[0.0, fixed + spawn / q[1:]]
    h = np.r_[0.0, np.full(3, PART_OVERHEAD)]
    sc = model.make(q, n_items=48, t_local=LOCAL_S, interp=interp, h=h,
                    local_works=False)
    sc.o_known = np.r_[0.0, spawn / q[1:] + PART_OVERHEAD]
    return sc


def straggler_lab(run_k, slow=True, fixed=FIXED_REMOTE, spawn=SPAWN_CPU_S,
                  fold=0.5):
    """Scaling lab (2-CPU containers, 64 items of ~75 ms): submitter + 3 peers,
    one peer at a tenth of the CPU when slow. Run 1 starts pool workers on
    fresh daemons; later runs reuse them. The code's rate estimate for the slow
    peer starts at the equal-peer prior and folds halfway per run (poolstats
    fold)."""
    q = np.array([2.0, 2.0, 2.0, 0.2 if slow else 2.0])
    est = np.array([2.0, 2.0, 2.0, 2.0])
    for _ in range(run_k - 1):
        est[3] = fold * est[3] + (1 - fold) * q[3]
    start = fixed + spawn / q[1:] if run_k == 1 else np.full(3, 0.0)
    interp = np.r_[0.0, start]
    h = np.r_[0.0, np.full(3, PART_OVERHEAD)]
    sc = model.make(q, n_items=64, t_local=64 * 0.075 / 2, interp=interp, h=h)
    sc.speed_est = est
    sc.o_known = np.r_[0.0, np.full(3, PART_OVERHEAD)]
    return sc
