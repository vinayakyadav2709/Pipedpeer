"""FEAT-B case table: the cost-model gates on an unsteady or distant link.

The daemon's /v1/pool/stats reports the link's mean bandwidth and RTT and
their deviations (link_bytes_per_sec[_dev], link_rtt_us, link_rtt_dev_us);
the gates plan with the pessimistic estimate (bandwidth k deviations under
the mean, RTT k deviations over, k = PIPEDPEER_LINK_K, default 1) and the
receipt carries rtt_ms, bw_bps and their deviations when known.

Rows:
1. steady link (mean 50 MB/s, dev 1%, RTT 20 ms): decisions as with mean only
2. link alternating 10/100 Mbit class (large dev): a borderline job stays local
3. same with PIPEDPEER_LINK_K=0: the job ships (k from config)
4. RTT 300 ms, small job: pandas gate declines (ships with RTT 0)
5. RTT 300 ms: numpy single-worker offload declines (ships with RTT 0)
6. only small transfers so far (RTT, no bandwidth): probe as today, RTT kept
7. receipt decision: rtt_ms, rtt_dev_ms, bw_bps, bw_dev_bps when known
8. older daemon (bandwidth only): bw_bps only; nothing known: no link keys
9. receipt part: daemon's per-peer link copied under links[peer]; absent otherwise
10. bad PIPEDPEER_LINK_K: k = 1, logged
"""
import copy

import pytest

from pipedpeer_shim import core, numpy_ops, stats, transfer

STEADY = {"link_bytes_per_sec": 50_000_000, "link_bytes_per_sec_dev": 500_000,
          "link_rtt_us": 20_000, "link_rtt_dev_us": 1_000}
UNSTEADY = {"link_bytes_per_sec": 40_000_000, "link_bytes_per_sec_dev": 30_000_000,
            "link_rtt_us": 20_000, "link_rtt_dev_us": 1_000}
FAR = {"link_bytes_per_sec": 50_000_000, "link_bytes_per_sec_dev": 0,
       "link_rtt_us": 300_000, "link_rtt_dev_us": 20_000}
NEAR = dict(FAR, link_rtt_us=0, link_rtt_dev_us=0)
MB64 = 64 * 10**6


@pytest.fixture
def lab(monkeypatch):
    saved = copy.deepcopy(stats._STATS)
    stats._STATS.update(remote_items=0, local_items=0, parts=[], decisions=[],
                        decisions_dropped=0)
    stats._SAID_FLOOR.clear()
    monkeypatch.setattr(core, "_URL", "http://127.0.0.1:1")
    monkeypatch.setattr(core, "_ENABLED", True)
    monkeypatch.setattr(core, "_FORCE", False)
    monkeypatch.setattr(core, "_NUM_SHARDS", 3)
    monkeypatch.setattr(numpy_ops, "_cluster_has_gpu", lambda: False)
    monkeypatch.delenv("PIPEDPEER_LINK_K", raising=False)
    monkeypatch.delenv("PIPEDPEER_SPILL_MIN", raising=False)
    calls = {"probe": 0}

    def probe(hdr, g, items, timeout):
        calls["probe"] += 1
        return [b""] * len(items)
    monkeypatch.setattr(transfer, "_pool_send", probe)

    def use(fields):
        transfer._BW_CACHE.update(t=None, bw=None)
        transfer._LINK.clear()
        monkeypatch.setattr(transfer, "_daemon_link", lambda: dict(fields))
    yield use, calls
    transfer._BW_CACHE.update(t=None, bw=None)
    transfer._LINK.clear()
    stats._STATS.clear()
    stats._STATS.update(saved)
    stats._SAID_FLOOR.clear()


def _spill(fields, use, nbytes, fpb):
    use(fields)
    return transfer._should_spill(nbytes, fpb, op="groupby")


def test_1_steady_link_same_decisions(lab):
    use, _ = lab
    mean_only = {"link_bytes_per_sec": STEADY["link_bytes_per_sec"]}
    for fpb in (16, 40, 64, 200):
        assert _spill(STEADY, use, MB64, fpb) == _spill(mean_only, use, MB64, fpb), fpb
    assert _spill(STEADY, use, MB64, 64) is True
    assert _spill(STEADY, use, MB64, 16) is False


def test_2_unsteady_link_borderline_stays_local(lab):
    use, _ = lab
    mean_only = {"link_bytes_per_sec": UNSTEADY["link_bytes_per_sec"]}
    assert _spill(mean_only, use, MB64, 64) is True      # ships on the mean
    assert _spill(UNSTEADY, use, MB64, 64) is False      # not on this link


def test_3_k_zero_uses_mean(lab, monkeypatch):
    use, _ = lab
    monkeypatch.setenv("PIPEDPEER_LINK_K", "0")
    assert _spill(UNSTEADY, use, MB64, 64) is True


def test_4_far_link_pandas_declines(lab):
    use, _ = lab
    assert _spill(NEAR, use, MB64, 40) is True
    assert _spill(FAR, use, MB64, 40) is False
    assert "rtt" in stats._STATS["decisions"][-1]["why"]


def _svd(fields, use):
    use(fields)
    return numpy_ops._numpy_should_offload(MB64, 370, 3, False, 1.5e9, op="numpy.linalg.svd")


def test_5_far_link_numpy_declines(lab):
    use, _ = lab
    assert _svd(NEAR, use) is True
    assert _svd(FAR, use) is False


def test_6_small_transfers_only_probe_keeps_rtt(lab):
    use, calls = lab
    use({"link_rtt_us": 30_000, "link_rtt_dev_us": 2_000})
    bw = transfer._measure_bandwidth()
    assert calls["probe"] == 1 and bw and bw > 0
    assert transfer._link_rtt() == pytest.approx(0.032)


def test_7_receipt_decision_link_fields(lab):
    use, _ = lab
    _spill(STEADY, use, MB64, 64)
    d = stats._STATS["decisions"][-1]
    assert d["rtt_ms"] == 20.0 and d["rtt_dev_ms"] == 1.0
    assert d["bw_bps"] == 50_000_000 and d["bw_dev_bps"] == 500_000


def test_8_receipt_older_daemon_and_unknown(lab, monkeypatch):
    use, _ = lab
    _spill({"link_bytes_per_sec": 50_000_000}, use, MB64, 64)
    d = stats._STATS["decisions"][-1]
    assert d["bw_bps"] == 50_000_000
    assert not {"rtt_ms", "rtt_dev_ms", "bw_dev_bps"} & set(d)

    def broken(*a, **k):
        raise RuntimeError("no peers")
    monkeypatch.setattr(transfer, "_pool_send", broken)
    _spill({}, use, MB64, 64)
    d = stats._STATS["decisions"][-1]
    assert d["choice"] == "local"
    assert not {"rtt_ms", "rtt_dev_ms", "bw_bps", "bw_dev_bps"} & set(d)


def test_9_receipt_part_links(lab):
    link = {"rtt_ms": 40.0, "rtt_dev_ms": 5.0, "bw_bps": 12_500_000, "bw_dev_bps": 100}
    stats._record("map", 3, True, receipt={"node": "n1", "parts": [
        {"where": "peer:10.0.0.2:4242", "items": 3, "ms": 1, "link": link}]})
    assert stats._STATS["parts"][-1]["links"] == {"10.0.0.2:4242": link}
    stats._record("map", 3, True, receipt={"node": "n1", "parts": [
        {"where": "peer:10.0.0.2:4242", "items": 3, "ms": 1}]})
    assert "links" not in stats._STATS["parts"][-1]


def test_10_bad_k_is_one_and_logged(lab, monkeypatch, capsys):
    monkeypatch.setenv("PIPEDPEER_LINK_K", "lots")
    monkeypatch.setattr(core, "_VERBOSE", True, raising=False)
    logged = []
    monkeypatch.setattr(transfer, "_log", lambda m: logged.append(m))
    assert transfer._link_k() == 1.0
    assert any("PIPEDPEER_LINK_K" in m for m in logged)
