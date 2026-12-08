"""Case table for S3: scale analysis over e24.csv (analyse_scale.py).

Rows (submitter 4 cores, peers 2 cores; N=4 -> 12 cores):
1. STRONG plain 300 s, auto 120 s at N=4: speedup 2.5, efficiency 2.5 / 3 = 0.833
2. NOOP force 20 s for 10,000 tasks: throughput 500 tasks/s
3. WEAK walls 60, 61, 62: per-peer time 61
4. COLD: the metric is join_s (90), not wall_s (30)
5. a group with 2 OK runs and 1 failed: kept, n=2, n_failed=1
6. a group with 1 OK run: excluded, listed with the reason
7. e24.csv lacking join_s: error naming the column
8. no plain rows: speedup and efficiency empty, never invented
9. constant walls: CI = median; spread walls: lo <= median <= hi
10. lan and cable rows: separate points, never pooled; cable speedup uses the plain baseline
11. COLD runs without join_s: not counted; under 2 left -> excluded
12. an unknown system: error naming it
13. vs_ray / vs_dask: an arm's median over the Ray / Dask median at the same point
14. end to end: every output file; the tex compiles when pdflatex exists
"""
import csv
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))

import analyse_scale as asc

COLS = asc.E24_COLS


def _rows(workload, n_peers, arms, profile="lan", ok=None, join=None):
    """arms: {system: [wall per repeat]}; ok: {system: [flag per repeat]};
    join: {system: [join_s per repeat]}."""
    out = []
    for system, walls in arms.items():
        flags = (ok or {}).get(system, [1] * len(walls))
        joins = (join or {}).get(system, [""] * len(walls))
        for i, (wall, flag, j) in enumerate(zip(walls, flags, joins)):
            out.append({
                "set": "scale", "n_peers": 0 if system == "plain" else n_peers,
                "profile": profile, "workload": workload, "system": system,
                "repeat": i + 1, "wall_s": wall, "result_ok": flag,
                "run_id": f"{workload}-{profile}-{n_peers}-{system}-{i}",
                "gate_choice": "distributed" if system.startswith("pipedpeer") else "",
                "remote_items": 4 if system.startswith("pipedpeer") else "",
                "local_items": 1 if system.startswith("pipedpeer") else "",
                "join_s": j, "emulated": 0, "git_commit": "abc1234",
            })
    return out


def _write(tmp_path, rows, cols=COLS):
    p = tmp_path / "e24.csv"
    with p.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore", lineterminator="\n")
        w.writeheader()
        for r in rows:
            w.writerow(r)
    return p


def _points(tmp_path, rows):
    return asc.analyse(asc.load_e24(_write(tmp_path, rows)), submitter_cores=4, peer_cores=2,
                       noop_items=10000)


def _get(points, **k):
    hit = [p for p in points if all(str(p[a]) == str(b) for a, b in k.items())]
    assert len(hit) == 1, (k, hit)
    return hit[0]


def test_strong_speedup_and_efficiency(tmp_path):
    rows = _rows("STRONG", 4, {"plain": [300, 300, 300], "pipedpeer": [120, 120, 120]})
    points, _ = _points(tmp_path, rows)
    p = _get(points, workload="STRONG", system="pipedpeer", n_peers=4)
    assert p["speedup"] == pytest.approx(2.5)
    assert p["efficiency"] == pytest.approx(2.5 / 3)


def test_noop_throughput(tmp_path):
    points, _ = _points(tmp_path, _rows("NOOP", 4, {"pipedpeer-force": [20, 20, 20]}))
    assert _get(points, system="pipedpeer-force")["throughput"] == pytest.approx(500)


def test_weak_per_peer(tmp_path):
    points, _ = _points(tmp_path, _rows("WEAK", 8, {"ray": [60, 61, 62]}))
    assert _get(points, system="ray")["per_peer_s"] == pytest.approx(61)


def test_cold_uses_join(tmp_path):
    rows = _rows("COLD", 4, {"dask": [30, 30, 30]}, join={"dask": [90, 90, 90]})
    points, _ = _points(tmp_path, rows)
    p = _get(points, system="dask")
    assert p["join_s"] == pytest.approx(90) and p["med"] == pytest.approx(30)


def test_failed_run_dropped_group_kept(tmp_path):
    rows = _rows("WEAK", 4, {"dask": [60, 61, 99]}, ok={"dask": [1, 1, 0]})
    points, excluded = _points(tmp_path, rows)
    p = _get(points, system="dask")
    assert p["n"] == 2 and p["n_failed"] == 1 and p["med"] == pytest.approx(60.5)
    assert excluded == []


def test_one_ok_run_excluded(tmp_path):
    rows = _rows("WEAK", 32, {"ray": [60, 61, 62]}, ok={"ray": [1, 0, 0]})
    points, excluded = _points(tmp_path, rows)
    assert points == []
    assert excluded[0]["system"] == "ray" and "1 OK" in excluded[0]["reason"]


def test_missing_column(tmp_path):
    rows = _rows("WEAK", 4, {"ray": [60, 61, 62]})
    with pytest.raises(asc.InputError, match="join_s"):
        asc.load_e24(_write(tmp_path, rows, cols=[c for c in COLS if c != "join_s"]))


def test_no_plain_no_speedup(tmp_path):
    points, _ = _points(tmp_path, _rows("STRONG", 4, {"ray": [100, 100, 100]}))
    p = _get(points, system="ray")
    assert p["speedup"] is None and p["efficiency"] is None


def test_ci(tmp_path):
    rows = _rows("WEAK", 4, {"ray": [60, 60, 60], "dask": [50, 60, 70, 55, 65]})
    points, _ = _points(tmp_path, rows)
    r, d = _get(points, system="ray"), _get(points, system="dask")
    assert r["lo"] == r["med"] == r["hi"] == 60
    assert d["lo"] <= d["med"] <= d["hi"] and d["lo"] < d["hi"]


def test_profiles_not_pooled(tmp_path):
    rows = _rows("STRONG", 16, {"plain": [300, 300, 300], "ray": [30, 30, 30]})
    rows += _rows("STRONG", 16, {"ray": [60, 60, 60]}, profile="cable")
    points, _ = _points(tmp_path, rows)
    assert _get(points, system="ray", profile="lan")["speedup"] == pytest.approx(10)
    assert _get(points, system="ray", profile="cable")["speedup"] == pytest.approx(5)


def test_cold_without_join_excluded(tmp_path):
    rows = _rows("COLD", 4, {"ray": [30, 30, 30]}, join={"ray": [80, "", ""]})
    points, excluded = _points(tmp_path, rows)
    assert points == [] and "join_s" in excluded[0]["reason"]


def test_unknown_system(tmp_path):
    rows = _rows("WEAK", 4, {"spark": [60, 61, 62]})
    with pytest.raises(asc.InputError, match="spark"):
        asc.load_e24(_write(tmp_path, rows))


def test_vs_baselines(tmp_path):
    rows = _rows("STRONG", 8, {"pipedpeer": [50, 50, 50], "ray": [100, 100, 100], "dask": [25, 25, 25]})
    points, _ = _points(tmp_path, rows)
    p = _get(points, system="pipedpeer")
    assert p["vs_ray"] == pytest.approx(0.5) and p["vs_dask"] == pytest.approx(2.0)


def test_end_to_end(tmp_path):
    rows = []
    for n in (4, 8, 16, 32):
        cores = 4 + 2 * n
        rows += _rows("STRONG", n, {"pipedpeer": [1200 / cores * 1.1] * 3, "pipedpeer-force": [1200 / cores * 1.05] * 3,
                                    "ray": [1200 / cores * 1.2] * 3, "dask": [1200 / cores * 1.15] * 3})
        rows += _rows("WEAK", n, {s: [60 + n / 8] * 3 for s in ("pipedpeer", "pipedpeer-force", "ray", "dask")})
        rows += _rows("NOOP", n, {"pipedpeer-force": [20] * 3, "ray": [10] * 3, "dask": [15] * 3})
        rows += _rows("COLD", n, {s: [30] * 3 for s in ("pipedpeer-force", "ray", "dask")},
                      join={s: [40 + n] * 3 for s in ("pipedpeer-force", "ray", "dask")})
    rows += _rows("STRONG", 4, {"plain": [300] * 3})
    rows += _rows("STRONG", 16, {"pipedpeer": [40] * 3, "ray": [45] * 3}, profile="cable")
    out, tex = tmp_path / "analysis", tmp_path / "gen"
    asc.main([str(_write(tmp_path, rows)), "--out", str(out), "--tex", str(tex)])
    for f in ("e24-points.csv", "e24-excluded.csv"):
        assert (out / f).stat().st_size > 0, f
    for f in ("scale-summary.tex", "scale-speedup.pdf", "scale-throughput.pdf", "scale-join.pdf"):
        assert (tex / f).stat().st_size > 0, f
    body = (tex / "scale-summary.tex").read_text()
    assert "\\ScaleSpeedupAutoLanThirtyTwo" in body
    if shutil.which("pdflatex"):
        doc = tmp_path / "doc.tex"
        doc.write_text("\\documentclass{article}\n\\begin{document}\n\\input{gen/scale-summary.tex}\n"
                       "Speedup \\ScaleSpeedupAutoLanThirtyTwo{} at 32 peers.\n\\end{document}\n")
        r = subprocess.run(["pdflatex", "-interaction=nonstopmode", "-halt-on-error", "doc.tex"],
                           cwd=tmp_path, capture_output=True, text=True)
        assert r.returncode == 0, r.stdout[-2000:]
