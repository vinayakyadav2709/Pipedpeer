"""Case table for B3: gate analysis over e23.csv (analyse_gate.py).

Rows (medians in seconds; d(x) = 0.05 x + 0.1, best = min(plain, force)):
1. plain 10, force 5, auto 5.2: correct, regret 1.04
2. plain 10, force 5, auto 9.8: wrong, regret 1.96
3. plain 2, force 3, auto 2.05: correct
4. plain 2, force 2.05, auto 2.4: tie, wrong (overhead counts)
5. plain 2, force 2.05, auto 2.15: tie, correct
6. ray 2.5 vs plain 2: ray_slower
7. ray 2.1 vs plain 2: not slower (within d)
8. an arm with result_ok=0: point excluded, listed
9. an arm with 2 OK repeats: excluded, listed
10. 96 points all correct: accuracy 1.0, Wilson lower ~0.96
11. e23.csv lacking plan_pred_s: error naming the column
12. rows from two layouts: summarised separately, never pooled
"""
import csv
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))

import analyse_gate as ag

COLS = ag.E23_COLS


def _rows(point, arms, reps=3, ok=None, layout="zone", set_="uneven", profile="lan"):
    """arms: {system: wall}; ok: {system: [result_ok per repeat]}."""
    out = []
    for system, wall in arms.items():
        oks = (ok or {}).get(system, [1] * reps)
        for i, flag in enumerate(oks):
            gate = system in ("pipedpeer", "pipedpeer-force")
            out.append({
                "set": set_, "profile": profile, "layout": layout,
                "workload": point, "system": system, "repeat": i + 1,
                "wall_s": wall, "result_ok": flag,
                "run_id": f"{point}-{system}-{i}",
                "gate_choice": ("distributed" if gate else ""),
                "remote_items": (4 if gate else ""), "local_items": (4 if gate else ""),
                "plan_pred_s": "", "plan_alone_s": "",
                "emulated": 1, "git_commit": "abc123",
            })
    return out


def _write(tmp_path, rows, cols=COLS):
    p = tmp_path / "e23.csv"
    with p.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore", lineterminator="\n")
        w.writeheader()
        for r in rows:
            w.writerow(r)
    return p


def _point(tmp_path, plain, force, auto, **extra):
    arms = {"plain": plain, "pipedpeer-force": force, "pipedpeer": auto, **extra}
    points, excluded = ag.analyse_points(ag.load_e23(_write(tmp_path, _rows("GT5_2", arms))))
    assert not excluded, excluded
    assert len(points) == 1
    return points[0]


def test_1_distribution_paid_and_auto_distributed(tmp_path):
    p = _point(tmp_path, 10, 5, 5.2)
    assert p["gate_correct"] is True
    assert p["best_static"] == "force"
    assert p["regret"] == pytest.approx(1.04)
    assert p["tie"] is False


def test_2_kept_local_when_distribution_paid(tmp_path):
    p = _point(tmp_path, 10, 5, 9.8)
    assert p["gate_correct"] is False
    assert p["regret"] == pytest.approx(1.96)


def test_3_local_best_auto_near_local(tmp_path):
    p = _point(tmp_path, 2, 3, 2.05)
    assert p["gate_correct"] is True
    assert p["best_static"] == "plain"


def test_4_tie_but_overhead_counts(tmp_path):
    p = _point(tmp_path, 2, 2.05, 2.4)
    assert p["tie"] is True
    assert p["gate_correct"] is False


def test_5_tie_and_correct(tmp_path):
    p = _point(tmp_path, 2, 2.05, 2.15)
    assert p["tie"] is True
    assert p["gate_correct"] is True


def test_6_ray_slower(tmp_path):
    p = _point(tmp_path, 2, 3, 2.05, ray=2.5)
    assert p["ray_slower"] is True
    assert p["dask_slower"] is None  # arm absent: not judged


def test_7_ray_within_d_not_slower(tmp_path):
    p = _point(tmp_path, 2, 3, 2.05, ray=2.1)
    assert p["ray_slower"] is False


def test_8_result_ok_0_excludes_point(tmp_path):
    rows = _rows("GT5_2", {"plain": 2, "pipedpeer-force": 3, "pipedpeer": 2},
                 reps=4, ok={"pipedpeer": [1, 1, 1, 0]})
    points, excluded = ag.analyse_points(ag.load_e23(_write(tmp_path, rows)))
    assert points == []
    assert len(excluded) == 1
    assert excluded[0]["workload"] == "GT5_2"
    assert "result_ok=0" in excluded[0]["reason"]
    assert "pipedpeer" in excluded[0]["reason"]


def test_9_two_ok_repeats_excluded(tmp_path):
    rows = _rows("GT5_2", {"plain": 2, "pipedpeer-force": 3}) + \
        _rows("GT5_2", {"pipedpeer": 2}, reps=2)
    points, excluded = ag.analyse_points(ag.load_e23(_write(tmp_path, rows)))
    assert points == []
    assert "2 OK repeats" in excluded[0]["reason"]


def test_10_96_points_all_correct_wilson(tmp_path):
    rows = []
    for i in range(96):
        rows += _rows(f"GT5_{i + 1}", {"plain": 10, "pipedpeer-force": 5, "pipedpeer": 5})
    points, excluded = ag.analyse_points(ag.load_e23(_write(tmp_path, rows)))
    assert len(points) == 96 and not excluded
    summ = ag.summarise(points)
    acc = [s for s in summ if s["metric"] == "accuracy" and s["scope"] == "all"]
    assert len(acc) == 1
    assert acc[0]["value"] == pytest.approx(1.0)
    assert acc[0]["n"] == 96
    assert acc[0]["ci_lo"] == pytest.approx(0.9616, abs=0.002)


def test_11_missing_column_named(tmp_path):
    cols = [c for c in COLS if c != "plan_pred_s"]
    p = _write(tmp_path, _rows("GT5_2", {"plain": 2}), cols=cols)
    with pytest.raises(ag.InputError, match="plan_pred_s"):
        ag.load_e23(p)


def test_12_layouts_never_pooled(tmp_path):
    rows = _rows("GT5_2", {"plain": 10, "pipedpeer-force": 5, "pipedpeer": 5.2}, layout="zone") + \
        _rows("GT5_2", {"plain": 10, "pipedpeer-force": 5, "pipedpeer": 9.8}, layout="regions")
    points, _ = ag.analyse_points(ag.load_e23(_write(tmp_path, rows)))
    assert len(points) == 2
    summ = ag.summarise(points)
    acc = {s["layout"]: s for s in summ if s["metric"] == "accuracy" and s["scope"] == "all"}
    assert set(acc) == {"zone", "regions"}
    assert acc["zone"]["value"] == 1.0 and acc["regions"]["value"] == 0.0
    assert all(s["layout"] in ("zone", "regions") for s in summ)


def test_unknown_result_ok_is_an_error(tmp_path):
    rows = _rows("GT5_2", {"plain": 2}, ok={"plain": [1, 1, "maybe"]})
    with pytest.raises(ag.InputError, match="result_ok"):
        ag.load_e23(_write(tmp_path, rows))


def test_missing_gate_arm_excluded(tmp_path):
    rows = _rows("GT5_2", {"plain": 2, "pipedpeer": 2})
    points, excluded = ag.analyse_points(ag.load_e23(_write(tmp_path, rows)))
    assert points == [] and "pipedpeer-force" in excluded[0]["reason"]


def test_end_to_end_outputs(tmp_path):
    rows = []
    for li, layout in enumerate(("zone", "regions")):
        for prof in ("lan", "fibre", "cable"):
            for g in (5, 50, 500):
                for s in (2, 10, 60):
                    rows += _rows(f"GT{g}_{s}", {"plain": s, "pipedpeer-force": s * 0.6 + g / 100,
                                                 "pipedpeer": s * 0.62, "ray": s * 1.3,
                                                 "dask": s * 0.9, "ray-pool": s * 1.5},
                                  layout=layout, profile=prof)
            rows += _rows("SVD_1", {"plain": 3, "pipedpeer-force": 4, "pipedpeer": 3},
                          layout=layout, profile=prof)
    rows += _rows("GT5_2", {"plain": 2, "pipedpeer-force": 3, "pipedpeer": 2},
                  ok={"plain": [1, 0, 1]}, set_="even")
    out, tex = tmp_path / "analysis", tmp_path / "gen"
    ag.main([str(_write(tmp_path, rows)), "--out", str(out), "--tex", str(tex)])
    for f in ("e23-points.csv", "e23-summary.csv", "e23-excluded.csv"):
        assert (out / f).stat().st_size > 0, f
    for f in ("gate-summary.tex", "gate-points.tex", "gate-regret-cdf.pdf", "gate-map.pdf"):
        assert (tex / f).stat().st_size > 0, f
    with (out / "e23-points.csv").open() as fh:
        pts = list(csv.DictReader(fh))
    assert len(pts) == 2 * 3 * 10
    for c in ("auto_med", "auto_lo", "auto_hi", "best_static", "gate_correct", "tie",
              "regret", "ray_slower", "dask_slower", "raypool_slower"):
        assert c in pts[0], c
    if shutil.which("pdflatex"):
        doc = tmp_path / "doc.tex"
        doc.write_text("\\documentclass{article}\\usepackage{longtable}\n"
                       "\\begin{document}\n\\input{gen/gate-summary.tex}\n"
                       "\\input{gen/gate-points.tex}\n"
                       "Accuracy \\GateAccuracyZone{} of \\GatePointsZone{} points.\n"
                       "\\end{document}\n")
        r = subprocess.run(["pdflatex", "-interaction=nonstopmode", "-halt-on-error", "doc.tex"],
                           cwd=tmp_path, capture_output=True, text=True)
        assert r.returncode == 0, r.stdout[-2000:]
