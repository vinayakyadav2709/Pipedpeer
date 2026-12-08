"""B1 case table: the gate's decision is in the receipt.

Each decisions[] entry carries choice (local | distributed | forced),
est_work_s (the gate's estimate of the work on the submitter), threshold_s
(the floor it compared against) and items, where the gate knows them; each
parts[] entry carries the daemon's plan_pred_s / plan_alone_s / plan_devices
when the daemon's reply had them, and no plan key otherwise.

Rows:
1. Pool map, tail work 0.2 s (< 0.5 s floor): choice=local, est~0.2, threshold 0.5, remote 0
2. Pool map, tail work 5 s, peers present: choice=distributed; parts[] plan_pred_s, plan_alone_s > 0
3. same with --distribute force: choice=forced
4. <= 4 items: choice=local, items <= 4
5. joblib, small work (the shared gate joblib calls): choice=local with est_work_s
6. numpy op below the offload size floor: choice=local, threshold_s set
7. no peers at all: choice=local, no plan keys, no crash
8. older daemon reply without plan fields: parts[] has no plan_* keys
"""
import copy
import pickle

import pytest

from pipedpeer_shim import core, numpy_ops, pool, pool_pacing, pool_race, stats, transfer
from pipedpeer_shim.transfer import _dumps, _loads

PLAN = {"plan_pred_s": 1.2, "plan_alone_s": 3.4, "plan_devices": 3}


def _sq(x):
    return x * x


@pytest.fixture
def receipt():
    saved = copy.deepcopy(stats._STATS)
    stats._STATS.update(remote_items=0, local_items=0, parts=[], decisions=[],
                        decisions_dropped=0)
    stats._SAID_FLOOR.clear()
    yield stats._STATS
    stats._STATS.clear()
    stats._STATS.update(saved)
    stats._SAID_FLOOR.clear()


def _daemon(plan):
    def send(header, globals_pickle, items, timeout, info, opener=None):
        vals = [_loads(b) for b in items]
        gvars = pickle.loads(globals_pickle)
        if pool_pacing._FUNC_KEY in gvars:
            fn = pickle.loads(gvars[pool_pacing._FUNC_KEY])
        else:
            ns = dict(gvars)
            exec(header["func_src"], ns)
            fn = ns[header["func_name"]]
        out = [fn(*v) if header["starmap"] else fn(v) for v in vals]
        info["receipt"] = dict({"node": "n1", "parts": [
            {"where": "peer:10.0.0.2:4242", "items": len(vals), "ms": 1}]}, **plan)
        return [_dumps(r) for r in out]
    return send


@pytest.fixture
def make_pool(monkeypatch):
    made = []

    def make(force=False, remote=True, plan=PLAN, cost=None):
        monkeypatch.setattr(pool, "_cluster_ready", lambda: remote)
        monkeypatch.setattr(core, "_FORCE", force)
        monkeypatch.setattr(core, "_ENABLED", True)
        monkeypatch.setattr(pool, "_OFFLOAD_HERE", False)
        monkeypatch.setattr(pool_race, "_OFFLOAD_HERE", False)
        monkeypatch.setattr(pool_race, "_cluster_pacing",
                            lambda: {"inflight": 2, "part_s": 0.5, "cores": 0, "peers": 1})
        monkeypatch.setattr(pool, "_pool_send", _daemon(plan))
        p = pool._ClusterPool(2)
        monkeypatch.setattr(p, "_resize", lambda: None)
        if cost is not None:
            # The head's measured per-item cost, fixed so the row's tail work is exact.
            def measure(func, items, starmap, catch):
                return [func(v) for v in items], cost
            monkeypatch.setattr(p, "_measure", measure)
        made.append(p)
        return p

    yield make
    for p in made:
        p.close()


def _one(receipt):
    assert len(receipt["decisions"]) == 1, receipt["decisions"]
    return receipt["decisions"][0]


def _tail(p, n):
    """How many of n items the gate weighs after the measuring head (pool._run)."""
    return n - max(p._measure_items, min(p._procs, n // 2))


def test_1_tail_under_floor_stays_local(make_pool, receipt):
    tail = _tail(make_pool(), 20)
    p = make_pool(cost=0.2 / tail)
    assert p.map(_sq, range(20)) == [x * x for x in range(20)]
    d = _one(receipt)
    assert d["choice"] == "local" and d["shipped"] is False
    assert d["est_work_s"] == pytest.approx(0.2)
    assert d["threshold_s"] == pytest.approx(pool._POOL_MIN_WORK) == pytest.approx(0.5)
    assert d["items"] == tail
    assert receipt["remote_items"] == 0


def test_2_tail_over_floor_distributes_with_plan(make_pool, receipt):
    p = make_pool(cost=5.0 / _tail(make_pool(), 20))
    assert p.map(_sq, range(20)) == [x * x for x in range(20)]
    d = _one(receipt)
    assert d["choice"] == "distributed"
    assert d["est_work_s"] == pytest.approx(5.0)
    shipped = [e for e in receipt["parts"] if e.get("ok") and e.get("ran_elsewhere")]
    assert shipped, receipt["parts"]
    for e in shipped:
        assert e["plan_pred_s"] > 0 and e["plan_alone_s"] > 0 and e["plan_devices"] == 3


def test_3_forced(make_pool, receipt):
    p = make_pool(force=True, cost=0.01)
    p.map(_sq, range(20))
    assert _one(receipt)["choice"] == "forced"


def test_3b_forced_small_map(make_pool, receipt):
    p = make_pool(force=True)
    p.map(_sq, [1, 2])
    d = _one(receipt)
    assert d["choice"] == "forced" and d["items"] == 2


def test_4_too_few_items_local(make_pool, receipt):
    p = make_pool()
    p.map(_sq, [1, 2, 3, 4])
    d = _one(receipt)
    assert d["choice"] == "local" and d["items"] <= 4


def test_5_joblib_gate_small_work(monkeypatch, receipt):
    monkeypatch.setattr(core, "_FORCE", False)
    assert stats._gate("joblib", 10, 0.01, 0.5, "tasks") is False
    d = _one(receipt)
    assert d["op"] == "joblib" and d["choice"] == "local"
    assert d["est_work_s"] == pytest.approx(0.1) and d["threshold_s"] == 0.5
    assert d["items"] == 10 and "tasks" in d["why"]


def test_5b_joblib_gate_big_work(monkeypatch, receipt):
    monkeypatch.setattr(core, "_FORCE", False)
    assert stats._gate("joblib", 10, 1.0, 0.5, "tasks") is True
    assert _one(receipt)["choice"] == "distributed"


def test_6_numpy_below_size_floor(monkeypatch, receipt):
    monkeypatch.setattr(core, "_URL", "http://127.0.0.1:1")
    monkeypatch.setattr(core, "_ENABLED", True)
    monkeypatch.setattr(core, "_FORCE", False)
    monkeypatch.setattr(core, "_NUM_SHARDS", 3)
    small = numpy_ops._spill_min() // 2
    for _ in range(3):           # said once per op, not once per call
        assert numpy_ops._numpy_should_offload(small, 64, 5, True, 2e11, op="np.dot") is False
    d = _one(receipt)
    assert d["choice"] == "local" and d["op"] == "np.dot"
    assert d["threshold_s"] > d["est_work_s"] > 0


def test_6b_pandas_below_size_floor(monkeypatch, receipt):
    monkeypatch.setattr(core, "_URL", "http://127.0.0.1:1")
    monkeypatch.setattr(core, "_ENABLED", True)
    monkeypatch.setattr(core, "_FORCE", False)
    monkeypatch.setattr(core, "_NUM_SHARDS", 3)
    assert transfer._should_spill(transfer._spill_min() // 2, 16, op="groupby") is False
    d = _one(receipt)
    assert d["choice"] == "local" and d["threshold_s"] > 0


def test_6c_numpy_forced(monkeypatch, receipt):
    monkeypatch.setattr(core, "_URL", "http://127.0.0.1:1")
    monkeypatch.setattr(core, "_ENABLED", True)
    monkeypatch.setattr(core, "_FORCE", True)
    monkeypatch.setattr(core, "_NUM_SHARDS", 3)
    big = max(numpy_ops._spill_min() * 2, 10**9)
    assert numpy_ops._numpy_should_offload(big, 64, 5, True, 2e11, op="np.dot") is True
    d = _one(receipt)
    assert d["choice"] == "forced" and d["est_work_s"] > 0


def test_7_no_peers(make_pool, receipt):
    p = make_pool(remote=False)
    assert p.map(_sq, range(20)) == [x * x for x in range(20)]
    p.map(_sq, range(20))
    d = _one(receipt)            # once per pool
    assert d["choice"] == "local"
    assert receipt["remote_items"] == 0
    assert not any(k.startswith("plan_") for e in receipt["parts"] for k in e)


def test_8_older_daemon_no_plan_keys(make_pool, receipt):
    p = make_pool(cost=1.0, plan={})
    p.map(_sq, range(20))
    assert receipt["parts"]
    assert not any(k.startswith("plan_") for e in receipt["parts"] for k in e)
