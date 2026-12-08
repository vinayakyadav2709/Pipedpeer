"""Division policies and the event-driven executor.

Every policy runs on the same Scenario (common random numbers). A machine is a
fluid pool: a part of n items with total cost c takes
h[m] + payload*n/bw[m] + c/speed[m] seconds on machine m once m is ready
(its missing environment has arrived and its interpreter has started).

Clone decisions use the dispatcher's view: a part's elapsed time counts from
when it was handed to a machine, whether that machine had started or not.
"""
from __future__ import annotations

import heapq
import logging
import math
from collections import deque
from dataclasses import dataclass, field

import numpy as np

from .model import Scenario, env_arrivals

log = logging.getLogger("divsim")

POLICIES = ["P0", "P1", "P2", "P3", "P4", "P5", "P6", "P6S"]
HAND_SETUP = 0.05     # poolStatsOverhead: the code's setup prior (poolstats.go)
BACKUP_FLOOR = 0.2    # schedule.BackupWorth floor
P6_FIRST_WAVE = 0.5   # share of each machine's Eq. 3 share sent as P6's first wave
UMR_ROUNDS = (1, 2, 4)  # RUMR phase-1 round sizes (geometric)
MAX_COPIES = 2


@dataclass
class Result:
    makespan: float
    used: set = field(default_factory=set)      # machines that ran any part
    shipped: set = field(default_factory=set)   # peers sent their environment
    parts: int = 0
    clones: int = 0


# ---------------------------------------------------------------- estimates
def eff_rate(sc: Scenario, m: int, est: bool = True) -> float:
    """Eq. 2: items/s including payload transfer."""
    sp = sc.speed_est[m] if est else sc.speed[m]
    bw = sc.bw_est[m] if est else sc.bw[m]
    per = sc.mean_cost / sp + (sc.payload / bw if m else 0.0)
    return 1.0 / per


def est_part(sc: Scenario, m: int, n: int) -> float:
    return sc.h[m] + n / eff_rate(sc, m)


def true_part(sc: Scenario, m: int, n: int, cost: float) -> float:
    pay = sc.payload * n / sc.bw[m] if m else 0.0
    return sc.h[m] + pay + cost / sc.speed[m]


def dlt(rates, setups, work, cand):
    """Eq. 3 + Algorithm 1: makespan T and the admitted devices."""
    order = sorted(cand, key=lambda i: setups[i])
    if not order:
        return math.inf, []
    r_sum = s_sum = 0.0
    t = math.inf
    used = []
    for k, i in enumerate(order):
        r_sum += rates[i]
        s_sum += rates[i] * setups[i]
        used.append(i)
        t = (work + s_sum) / r_sum
        nxt = setups[order[k + 1]] if k + 1 < len(order) else math.inf
        if t <= nxt:
            break
    return t, used


def round_shares(raw: dict, total: int) -> dict:
    """Largest-remainder rounding of real shares to integers summing to total."""
    if not raw:
        return {}
    s = sum(raw.values())
    scaled = {k: (v / s * total if s > 0 else total / len(raw)) for k, v in raw.items()}
    out = {k: int(math.floor(v)) for k, v in scaled.items()}
    left = total - sum(out.values())
    for k in sorted(scaled, key=lambda k: scaled[k] - out[k], reverse=True)[:left]:
        out[k] += 1
    return out


def setup_aware(sc: Scenario, cand, est: bool, order=None):
    """Setup = env arrival (missing bytes over the shared uplink) + interpreter
    + part overhead, re-solved until the admitted set is stable (P6, oracle)."""
    bw = sc.bw_est if est else sc.bw
    interp = sc.interp_est if est else sc.interp
    rates = [eff_rate(sc, m, est) for m in range(sc.machines)]
    peers = {m for m in cand if m}
    while True:
        arr = env_arrivals(sc.missing, bw, sc.uplink, peers, order)
        o = [0.0 if m == 0 else arr[m] + interp[m] + sc.h[m] for m in range(sc.machines)]
        o = [x if math.isfinite(x) else math.inf for x in o]
        live = [m for m in cand if (m == 0 or m in peers) and math.isfinite(o[m])]
        t, adm = dlt(rates, o, sc.n_items, live)
        if {m for m in adm if m} == peers:
            return t, adm, o, rates
        peers = {m for m in adm if m}


def oracle(sc: Scenario) -> float:
    """Approximate lower bound: fluid Eq. 3 with true speeds, setups and
    uplink sharing, best of fair and smallest-first shipping."""
    cand = [m for m in range(sc.machines) if m or sc.local_works]
    best = sc.t_local if sc.local_works else math.inf
    order = sorted(range(1, sc.machines), key=lambda m: sc.missing[m])
    for o in (None, order):
        t, _, _, _ = setup_aware(sc, cand, est=False, order=o)
        best = min(best, t)
    return best


# ------------------------------------------------------------------ engine
class _Part:
    __slots__ = ("lo", "hi", "n", "cost", "owner", "dispatch", "expected", "copies", "done")

    def __init__(self, lo, hi, cost, owner, dispatch, expected):
        self.lo, self.hi, self.n, self.cost = lo, hi, hi - lo, cost
        self.owner, self.dispatch, self.expected = owner, dispatch, expected
        self.copies = {}
        self.done = False


class _Engine:
    def __init__(self, sc, participants, ready, static, pull, chunk_fn, clone,
                 setup_belief):
        self.sc = sc
        self.cum = np.concatenate([[0.0], np.cumsum(sc.costs)])
        self.N = sc.n_items
        self.part_of = participants
        self.ready = ready
        self.pull = pull
        self.chunk_fn = chunk_fn
        self.clone = clone
        self.o = setup_belief
        self.parts = []
        self.queue = {m: deque() for m in participants}
        self.busy = {m: None for m in participants}
        self.ver = {m: 0 for m in participants}
        self.alive = {m: True for m in participants}
        self.is_ready = {m: False for m in participants}
        self.ptr = 0
        self.done_items = 0
        self.heap = []
        self.seq = 0
        self.used = set()
        self.clones = 0
        self.poll = max(0.01, sc.t_local / 200)
        for m in participants:
            t_exp = self.o[m]
            for n in static.get(m, []):
                if n <= 0:
                    continue
                t_exp += est_part(sc, m, n)
                p = self._new_part(n, m, 0.0, t_exp)
                self.queue[m].append(p)

    def _new_part(self, n, owner, dispatch, expected):
        lo, hi = self.ptr, self.ptr + n
        self.ptr = hi
        p = _Part(lo, hi, float(self.cum[hi] - self.cum[lo]), owner, dispatch, expected)
        self.parts.append(p)
        return p

    def _push(self, t, kind, m, p=None):
        self.seq += 1
        heapq.heappush(self.heap, (t, self.seq, kind, m, p, self.ver.get(m, 0)))

    def _start(self, m, p, t):
        self.ver[m] += 1
        self.busy[m] = p
        p.copies[m] = t
        self.used.add(m)
        self._push(t + true_part(self.sc, m, p.n, p.cost), "done", m, p)

    def _free(self, m):
        p = self.busy[m]
        if p is not None:
            p.copies.pop(m, None)
        self.busy[m] = None
        self.ver[m] += 1

    def _outstanding(self):
        return [p for p in self.parts if not p.done]

    def _pick_clone(self, m, t):
        sc = self.sc
        best, best_gain = None, -math.inf
        thr_backup = max(self.o[m], BACKUP_FLOOR)
        for p in self._outstanding():
            if m in p.copies or len(p.copies) >= MAX_COPIES:
                continue
            elapsed = t - p.dispatch
            exp = p.expected - p.dispatch
            rem = exp - elapsed if elapsed <= exp else max(elapsed - exp, exp)
            gain = rem - est_part(sc, m, p.n)
            thr = thr_backup if self.clone == "backup" else 0.0
            if gain > thr and gain > best_gain:
                best, best_gain = p, gain
        return best

    def _act(self, m, t):
        if not (self.alive[m] and self.is_ready[m]) or self.busy[m] is not None:
            return
        q = self.queue[m]
        while q:
            p = q.popleft()
            if not p.done and m not in p.copies:
                self._start(m, p, t)
                return
        if self.pull and self.ptr < self.N:
            n = max(1, min(self.N - self.ptr, self.chunk_fn(self.N - self.ptr, m)))
            p = self._new_part(n, m, t, t + est_part(self.sc, m, n))
            self._start(m, p, t)
            return
        if self.clone and self.done_items < self.N:
            p = self._pick_clone(m, t)
            if p is not None:
                self.clones += 1
                # a waiting copy in another queue is simply skipped later
                self._start(m, p, t)
                return
            self._push(t + self.poll, "wake", m)

    def run(self):
        sc = self.sc
        for m in self.part_of:
            if math.isfinite(self.ready[m]):
                self._push(self.ready[m], "ready", m)
        if sc.death is not None and sc.death[0] in self.alive:
            self._push(sc.death[1], "death", sc.death[0])
        horizon = 1e3 * sc.t_local + 1e5
        while self.heap:
            t, _, kind, m, p, ver = heapq.heappop(self.heap)
            if t > horizon:
                log.warning("simulation passed its horizon at %.1f s; reporting inf", t)
                break
            if kind == "ready":
                self.is_ready[m] = True
                self._act(m, t)
            elif kind == "death":
                self.alive[m] = False
                self._free(m)
                self.queue[m].clear()
                # its unstarted static parts stay outstanding for clones
            elif kind == "wake":
                self._act(m, t)
            elif kind == "done":
                if ver != self.ver[m] or not self.alive[m]:
                    continue
                self._free(m)
                if not p.done:
                    p.done = True
                    self.done_items += p.n
                    if self.done_items >= self.N:
                        return t
                    for o in list(p.copies):
                        self._free(o)
                        self._push(t, "wake", o)
                self._act(m, t)
        return math.inf


# ---------------------------------------------------------------- policies
def _participants(sc):
    return [m for m in range(sc.machines) if m or sc.local_works]


def _ready(sc, ship, order=None):
    arr = env_arrivals(sc.missing, sc.bw, sc.uplink, ship, order)
    return np.array([0.0 if m == 0 else arr[m] + sc.interp[m] for m in range(sc.machines)])


def _fac2(n_workers):
    return lambda rem, m: int(math.ceil(rem / (2 * n_workers)))


def run(policy: str, sc: Scenario) -> Result:
    if policy == "P0":
        return Result(sc.t_local, {0}, set(), 1, 0)
    parts = _participants(sc)
    peers = {m for m in parts if m}
    zero = np.zeros(sc.machines)
    ship, order = peers, None
    static, pull, chunk, clone, belief = {}, False, None, None, zero

    if policy == "P1":
        static = {m: [n] for m, n in round_shares({m: 1.0 for m in parts}, sc.n_items).items()}
    elif policy == "P2":
        o = sc.o_known if sc.o_known is not None else np.maximum(HAND_SETUP, sc.h)
        o = np.where(np.arange(sc.machines) == 0, 0.0, o)
        rates = [eff_rate(sc, m) for m in range(sc.machines)]
        t, adm = dlt(rates, o, sc.n_items, parts)
        raw = {m: max(0.0, (t - o[m]) * rates[m]) for m in adm}
        static = {m: [n] for m, n in round_shares(raw, sc.n_items).items()}
        clone, belief = "backup", o
    elif policy == "P3":
        o = np.where(np.arange(sc.machines) == 0, 0.0, sc.h)
        rates = [eff_rate(sc, m) for m in range(sc.machines)]
        f1 = 1.0 - min(0.5, max(0.1, sc.rate_err))
        w1 = int(round(f1 * sc.n_items))
        t, adm = dlt(rates, o, w1, parts)
        raw = {m: max(0.0, (t - o[m]) * rates[m]) for m in adm}
        tot = sum(UMR_ROUNDS)
        for m, n in round_shares(raw, w1).items():
            r = round_shares({k: v / tot for k, v in enumerate(UMR_ROUNDS)}, n)
            static[m] = [r[k] for k in range(len(UMR_ROUNDS))]
        pull, chunk, belief = True, _fac2(len(parts)), o
    elif policy in ("P4", "P5"):
        pull, chunk, clone = True, _fac2(len(parts)), "tail"
        if policy == "P5":
            order = sorted(peers, key=lambda m: sc.missing[m])
    elif policy in ("P6", "P6S"):
        # P6S: sensitivity variant shipping smallest-first like P5
        if policy == "P6S":
            order = sorted(peers, key=lambda m: sc.missing[m])
        t, adm, o, rates = setup_aware(sc, parts, est=True, order=order)
        if sc.local_works and 0 not in adm:
            adm = [0] + adm
        ship = {m for m in adm if m}
        parts = sorted(adm)
        raw = {m: max(0.0, (t - o[m]) * rates[m]) for m in parts}
        first = {m: int(P6_FIRST_WAVE * v) for m, v in raw.items()}
        static = {m: [n] for m, n in first.items() if n > 0}
        r_sum = sum(rates[m] for m in parts)
        pull, clone = True, "tail"
        chunk = lambda rem, m: int(math.ceil(rem / 2 * rates[m] / r_sum))
        belief = np.array([o[m] if math.isfinite(o[m]) else 0.0 for m in range(sc.machines)])
    else:
        raise ValueError(f"unknown policy {policy}")

    ready = _ready(sc, ship, order)
    eng = _Engine(sc, parts, ready, static, pull, chunk, clone, belief)
    if not pull and eng.ptr < sc.n_items:
        raise AssertionError(f"{policy}: static plan covers {eng.ptr}/{sc.n_items} items")
    ms = eng.run()
    return Result(ms, eng.used, set(ship) & eng.used | set(ship), len(eng.parts), eng.clones)
