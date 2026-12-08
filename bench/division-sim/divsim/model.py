"""Scenario description and the network model shared by every policy.

Units: time in seconds, work in cost units (the submitter's pool does
`speed[0]` units per second), bytes and bytes per second.
Machine 0 is the submitter; machines 1..P are peers.
"""
from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np

MBIT = 1e6 / 8  # bytes per second in one Mbit/s


@dataclass
class Scenario:
    speed: np.ndarray          # true cost units / s (straggler slowdown applied)
    speed_est: np.ndarray      # what the scheduler believes (no straggler, with error)
    costs: np.ndarray          # cost units per item, in submission order
    missing: np.ndarray        # environment bytes each machine lacks (0 = warm)
    bw: np.ndarray             # link bytes / s to each machine (inf for the submitter)
    bw_est: np.ndarray         # measured bandwidth, with error
    uplink: float              # submitter uplink shared by environment transfers
    interp: np.ndarray         # interpreter + pool start once the environment is there
    interp_est: np.ndarray
    h: np.ndarray              # fixed cost of each part sent to a machine (0 local)
    payload: float = 0.0       # bytes per item each way that matter (sent once)
    local_works: bool = True   # the submitter's own cores take work
    death: tuple | None = None  # (machine, time): machine stops, its running part is lost
    rate_err: float = 0.0      # error magnitude the scheduler is told (RUMR input)
    o_known: np.ndarray | None = None  # per-part overhead the code has learned (P2), if any
    tags: dict = field(default_factory=dict)

    @property
    def n_items(self) -> int:
        return len(self.costs)

    @property
    def machines(self) -> int:
        return len(self.speed)

    @property
    def t_local(self) -> float:
        return float(self.costs.sum() / self.speed[0])

    @property
    def mean_cost(self) -> float:
        return float(self.costs.mean())


def env_arrivals(missing, bw, uplink, ship, order=None):
    """Time each machine's missing environment has arrived.

    `ship` is the set of machines that receive their environment; others get
    inf. Transfers share the submitter uplink max-min fairly, each capped by
    its own link. With `order`, transfers run one at a time in that order
    (each at min(link, uplink)), as a placement-ranked shipper would.
    """
    n = len(missing)
    out = np.full(n, np.inf)
    out[0] = 0.0
    for m in range(1, n):
        if m in ship and missing[m] <= 0:
            out[m] = 0.0
    todo = [m for m in range(1, n) if m in ship and missing[m] > 0]
    if not todo:
        return out
    if order is not None:
        t = 0.0
        for m in [m for m in order if m in todo]:
            t += missing[m] / min(bw[m], uplink)
            out[m] = t
        return out
    rem = {m: float(missing[m]) for m in todo}
    t = 0.0
    while rem:
        # water-filling: equal share of the uplink, capped links free their surplus
        act = sorted(rem, key=lambda m: bw[m])
        cap = uplink
        rate = {}
        for i, m in enumerate(act):
            share = cap / (len(act) - i)
            r = min(bw[m], share)
            rate[m] = r
            cap -= r
        dt = min(rem[m] / rate[m] for m in act)
        t += dt
        for m in act:
            rem[m] -= rate[m] * dt
            if rem[m] <= 1e-6 * max(1.0, missing[m]):
                out[m] = t
                del rem[m]
    return out


def make(speeds, n_items=100, t_local=10.0, cv=0.0, missing=None, bw_mbit=None,
         uplink_mbit=None, interp=None, h=None, payload=0.0, est_err=None,
         straggler=None, local_works=True, death=None, rate_err=0.0, seed=0):
    """Build a scenario from per-machine lists (index 0 = submitter).

    speeds are relative; work is scaled so the submitter alone takes t_local.
    est_err: per-machine multiplicative error on speed (and bandwidth,
    interpreter) estimates, e.g. [0, 0.5, -0.4]. straggler: (machine, factor).
    """
    rng = np.random.default_rng(seed)
    speeds = np.asarray(speeds, float)
    n = len(speeds)
    if cv > 0:
        k = 1.0 / cv**2
        c = rng.gamma(k, 1.0 / k, n_items)
    else:
        c = np.ones(n_items)
    c = c * (t_local * speeds[0] / c.sum())
    z = np.zeros(n)
    missing = z.copy() if missing is None else np.asarray(missing, float)
    bw = np.full(n, 1000 * MBIT) if bw_mbit is None else np.asarray(bw_mbit, float) * MBIT
    bw[0] = np.inf
    up = float(bw[1:].max()) if (uplink_mbit is None and n > 1) else (uplink_mbit or 1000) * MBIT
    interp = z.copy() if interp is None else np.asarray(interp, float)
    h = z.copy() if h is None else np.asarray(h, float)
    err = z.copy() if est_err is None else np.asarray(est_err, float)
    true = speeds.copy()
    if straggler is not None:
        true[straggler[0]] /= straggler[1]
    return Scenario(
        speed=true, speed_est=speeds * (1 + err), costs=c, missing=missing,
        bw=bw, bw_est=bw * (1 + err), uplink=up, interp=interp,
        interp_est=interp * (1 + err), h=h, payload=payload,
        local_works=local_works, death=death, rate_err=rate_err)
