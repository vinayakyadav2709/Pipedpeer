"""The run receipt: counters and decisions, written at exit."""
import atexit
import os
import threading

from pipedpeer_shim import core, record
from pipedpeer_shim.core import (
    _log,
)


# What interception actually did, as opposed to what it was supposed to do.
# Every primitive here can fall back to local work on failure, which makes the
# results identical whether the cluster did all of the work or none of it —
# that is precisely how Pool.map shipped for months distributing nothing.
# Success was silent and failure was a log line nobody read, so there was no
# signal to assert on. These counters are that signal: PIPEDPEER_RECEIPT names
# a file to write them to at exit, and the tests fail on a receipt that shows
# no remote work.
#
# remote_items counts items a daemon reported running on ANOTHER machine.
# dispatched_items counts everything handed to the cluster layer, which is a
# weaker claim: a daemon with no eligible peers runs the chunk itself, and
# calling that distributed work would be the same comfortable half-truth this
# receipt exists to prevent. When the two differ, the gap is work that went
# out to a socket and came straight back.
# shipped_pickled counts items whose kernel could only travel by value -
# a lambda, a closure, a method. Those used to be the whole of
# "unshippable", so without a counter of its own the fix would show up only
# as that number falling, which is indistinguishable from the workload
# changing shape. It is a subset of dispatched_items, not a peer of it.
_STATS = {"remote_items": 0, "local_items": 0, "dispatched_items": 0,
          "remote_failures": 0, "unshippable": 0, "shipped_pickled": 0,
          "parts": [], "by_where": {}, "decisions": [], "decisions_dropped": 0,
          "mapped_items": 0, "remote_used": 0,
          "races_lost": 0, "wasted_peer_s": 0.0}
# races_lost counts remote chunks that won no item (local finished them
# first; the losing request is cancelled), and wasted_peer_s the seconds those
# requests were out: peer time spent on results thrown away (F20).
# mapped_items counts items handed to an intercepted map, once each.
# remote_used counts those whose kept result came from another machine. The
# two counters above it count work done, and with local cores racing slow
# remote chunks an item can be computed twice - so they can sum to more than
# was mapped, and only these two say what the run's results are made of.
_STATS_LOCK = threading.Lock()
# Run-record steps the daemons recorded (C24 dicts, already carrying the
# machine that ran them: a peer's node id for a remote part), appended to the
# receipt's "steps" as they are; record.step would stamp them with this job's
# machine.
_RELAYED_STEPS = []
# The pid that actually intercepted something, claimed on the first record.
# Pool workers and multiprocessing's own helper processes (the forkserver, on
# 3.14+) import this shim as well and reach exit with pristine counters; if
# any of them wrote, it would erase the real receipt. Only the process that
# did the work owns the file.
_RECEIPT_OWNER = [None]


def _claim_receipt():
    if _RECEIPT_OWNER[0] is None:
        _RECEIPT_OWNER[0] = os.getpid()


def _record(kind, items, ok, error="", ms=0.0, receipt=None):
    """Record the outcome of one offload attempt.

    receipt is the daemon's own account of where the parts ran; without one
    (an older daemon) the items are counted as dispatched but not as remote,
    because we have no evidence either way and guessing in our own favour is
    how this went unnoticed the first time."""
    elsewhere = 0
    here = 0
    where_n = {}
    by_peer = {}
    link_of = {}
    for p in (receipt or {}).get("parts", []):
        w = str(p.get("where", "")) or "local"
        n = int(p.get("items", 0))
        where_n[w] = where_n.get(w, 0) + n
        if w.startswith("peer:"):
            elsewhere += n
            by_peer[w[5:]] = by_peer.get(w[5:], 0) + n
            # The daemon's view of that peer's link (RTT, bandwidth and
            # their deviations) when it had one; the last part's wins.
            if isinstance(p.get("link"), dict) and p["link"]:
                link_of[w[5:]] = p["link"]
        else:
            here += n
    with _STATS_LOCK:
        _claim_receipt()
        if ok:
            _STATS["dispatched_items"] += items
            _STATS["remote_items"] += elsewhere
            _STATS["local_items"] += here
            for w, n in where_n.items():
                _STATS["by_where"][w] = _STATS["by_where"].get(w, 0) + n
        elif error == "unshippable":
            _STATS["unshippable"] += items
        else:
            _STATS["remote_failures"] += 1
        entry = {"kind": kind, "items": items, "ok": ok,
                 "error": error, "ms": round(ms, 1)}
        if ok:
            entry["ran_elsewhere"] = elsewhere
            entry["ran_on_origin"] = here
            if receipt:
                entry["via"] = receipt.get("node", "")
                # The daemon's split plan for this chunk: predicted makespan,
                # best single device, devices admitted. An older daemon, a
                # headcount split or a chunk with no peer sends none, and the
                # entry then has no plan key at all rather than a zero.
                for k in _PLAN_KEYS:
                    if receipt.get(k):
                        entry[k] = receipt[k]
            if by_peer:
                entry["peers"] = by_peer
            if link_of:
                entry["links"] = link_of
        _STATS["parts"].append(entry)


# Every time a cost model weighs shipping work against keeping it here, and
# why it decided as it did. The counters above say what happened; this says
# what the shim was thinking, which is the question when a run that should
# have spread out stayed home. Capped: a loop calling np.dot a million times
# must not grow the receipt without bound.
_MAX_DECISIONS = 100
# The cost models' reasons (v) and, beside them, the numbers they compared:
# est (seconds of work here) and thr (seconds the other way, or the floor's
# equivalent in seconds); floor marks a "too small to consider" answer.
_WHY = {"v": "", "est": None, "thr": None, "floor": False, "link": None}
_PLAN_KEYS = ("plan_pred_s", "plan_alone_s", "plan_devices")
# Ops already said to be under the size floor: said once per op, as a loop of
# small numpy calls must not fill the capped decision list.
_SAID_FLOOR = set()


def _decide(op, shipped, why, nbytes=0, choice=None, est_work_s=None,
            threshold_s=None, items=None, link=None):
    """One gate decision for the receipt. choice is "local", "distributed"
    or "forced" (the gate was skipped); by default it follows shipped.
    est_work_s, threshold_s and items are written only when known; link
    (rtt_ms, rtt_dev_ms, bw_bps, bw_dev_bps) holds only the known fields."""
    if choice is None:
        choice = "distributed" if shipped else "local"
    d = {"op": op, "shipped": bool(shipped), "why": why,
         "mb": round(nbytes / 1e6, 1), "choice": choice}
    if est_work_s is not None:
        d["est_work_s"] = float("%.6g" % est_work_s)
    if threshold_s is not None:
        d["threshold_s"] = float("%.6g" % threshold_s)
    if items is not None:
        d["items"] = int(items)
    if link:
        d.update(link)
    with _STATS_LOCK:
        _claim_receipt()
        if len(_STATS["decisions"]) >= _MAX_DECISIONS:
            _STATS["decisions_dropped"] += 1
            return
        _STATS["decisions"].append(d)


def _gate(op, n, cost, floor, noun="items"):
    """The work gate Pool.map and joblib share: ship n units of cost seconds
    each when their total is over floor seconds, or always when forced.
    Records the decision; returns whether to ship."""
    est = n * cost
    if not core._FORCE and est < floor:
        _decide(op, False, "%d %s x %.3fs = %.2fs of work, under the %.2fs worth a round trip"
                % (n, noun, cost, est, floor), choice="local",
                est_work_s=est, threshold_s=floor, items=n)
        return False
    _decide(op, True, "forced" if core._FORCE else
            "%d %s x %.3fs = %.2fs of work, over the %.2fs worth a round trip"
            % (n, noun, cost, est, floor),
            choice="forced" if core._FORCE else "distributed",
            est_work_s=est, threshold_s=floor, items=n)
    return True


def _why_reset():
    _WHY.update(v="", est=None, thr=None, floor=False, link=None)


def _decide_cost(op, shipped, nbytes):
    """Record a numpy/pandas cost-model answer from _WHY, when the model got
    far enough to have one. Under-the-floor answers are said once per op."""
    if not _WHY["v"]:
        return
    if _WHY["floor"]:
        with _STATS_LOCK:
            if op in _SAID_FLOOR:
                return
            _SAID_FLOOR.add(op)
    _decide(op, shipped, _WHY["v"], nbytes,
            choice=("forced" if shipped and core._FORCE else
                    "distributed" if shipped else "local"),
            est_work_s=_WHY["est"], threshold_s=_WHY["thr"], link=_WHY["link"])


def _add_stat(key, n):
    with _STATS_LOCK:
        _claim_receipt()
        _STATS[key] += n


def _record_local(items):
    with _STATS_LOCK:
        _claim_receipt()
        _STATS["local_items"] += items
        _STATS["by_where"]["local"] = _STATS["by_where"].get("local", 0) + items


@atexit.register
def _write_receipt():
    # The daemon reads this file and returns it on the job's done frame, so
    # the receipt reaches history, "job --receipt" and /ui without a stderr line.
    path = os.environ.get("PIPEDPEER_RECEIPT")
    if not path or _RECEIPT_OWNER[0] != os.getpid():
        return
    import json
    with _STATS_LOCK:
        # The run record's steps (C24) ride in the receipt under "steps".
        rec = record.into(dict(_STATS))
        rec["steps"] = rec["steps"] + list(_RELAYED_STEPS)
        body = json.dumps(rec)
    try:
        with open(path, "w") as f:
            f.write(body)
    except Exception as e:
        _log("could not write receipt file %s: %r" % (path, e))


# Cost-model inputs from the run record (C24), not from a second timer: the
# compute/send steps record.py already holds say how fast each machine is and
# what an operation costs per byte. Pure functions of a step list, so the
# shim's cost models (numpy_ops, pandas_ops, transfer) can ask at any point.

def _record_steps():
    try:
        from pipedpeer_shim import record
    except ImportError:  # record.py still sits beside sitecustomize.py (U03 moves it)
        import record
    return record.steps()


def speed_index(steps=None, ref=None):
    """Per-machine compute speed, bytes processed per second relative to ref
    (default: this job's machine, else the fastest). {machine: index}."""
    if steps is None:
        steps = _record_steps()
    if ref is None:
        ref = os.environ.get("PIPEDPEER_NODE_ID", "")
    nbytes, ns = {}, {}
    for s in steps:
        if s.get("step") != "compute" or not s.get("bytes") or s.get("dur_ns", 0) <= 0:
            continue
        m = s.get("node") or s.get("machine", "")
        nbytes[m] = nbytes.get(m, 0) + s["bytes"]
        ns[m] = ns.get(m, 0) + s["dur_ns"]
    rate = {m: nbytes[m] / ns[m] for m in nbytes}
    if not rate:
        return {}
    base = rate.get(ref) or max(rate.values())
    return {m: r / base for m, r in rate.items()}


def op_cost(steps=None):
    """Per step name, the least-squares fit seconds = a + b * bytes over the
    recorded steps: {name: (a, b)}. Needs two distinct sizes; with one size,
    the cost is all per-byte (a = 0)."""
    if steps is None:
        steps = _record_steps()
    pts = {}
    for s in steps:
        if s.get("bytes") and s.get("dur_ns", 0) > 0:
            pts.setdefault(s["step"], []).append((s["bytes"], s["dur_ns"] / 1e9))
    out = {}
    for name, xy in pts.items():
        n = len(xy)
        mx = sum(x for x, _ in xy) / n
        my = sum(y for _, y in xy) / n
        sxx = sum((x - mx) ** 2 for x, _ in xy)
        if sxx == 0:
            out[name] = (0.0, my / mx)
            continue
        b = sum((x - mx) * (y - my) for x, y in xy) / sxx
        a = my - b * mx
        if b < 0 or a < 0:  # noise on a narrow size range: fall back to per-byte
            _log("op_cost: fit for %s gave a=%.3g b=%.3g; using mean per-byte cost" % (name, a, b))
            a, b = 0.0, my / mx
        out[name] = (a, b)
    return out


def predict(name, nbytes, costs=None):
    """Seconds a step of nbytes is expected to take, or None when unmeasured."""
    if costs is None:
        costs = op_cost()
    ab = costs.get(name)
    if ab is None:
        return None
    return ab[0] + ab[1] * nbytes
