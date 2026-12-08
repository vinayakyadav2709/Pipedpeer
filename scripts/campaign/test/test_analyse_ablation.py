"""Case table for ABL-1: the dispatch-floor ablation (analyse_ablation.py over e23.csv).

The floor PIPEDPEER_POOL_MIN_WORK runs at 0.25x (pipedpeer-mw025x), 1x (the
pipedpeer arm) and 4x (pipedpeer-mw4x); each is judged against the point's own
plain and force medians with analyse_gate's rule (d(x) = 0.05 x + 0.1).
1. plain 2, force 1; auto 1.0 at 1x, 1.0 at 0.25x, 2.0 at 4x: 1x and 0.25x correct,
   4x wrong with regret 2.0
2. the share of distributed runs per floor comes from gate_choice
3. a point without ablation arms: not in the ablation output
4. an ablation arm with 2 OK repeats: that floor excluded at that point, listed with the reason
5. analyse_gate ignores ablation rows: a failing ablation arm never excludes the main point
6. summary: accuracy per floor with a Wilson CI, over the points where every floor is valid
7. gate-ablation.tex: macros and a table; compiles when pdflatex exists
8. layouts are summarised separately
"""
import csv
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(HERE))

import analyse_ablation as ab
import analyse_gate as ag

COLS = ag.E23_COLS


def _rows(point, arms, reps=3, ok=None, layout="zone", profile="lan", choice=None):
    out = []
    for system, wall in arms.items():
        flags = (ok or {}).get(system, [1] * reps)
        for i, flag in enumerate(flags):
            gate = system.startswith("pipedpeer")
            ch = (choice or {}).get(system, ["distributed"] * reps)[i] if gate else ""
            out.append({
                "set": "uneven", "profile": profile, "layout": layout, "workload": point,
                "system": system, "repeat": i + 1, "wall_s": wall, "result_ok": flag,
                "run_id": f"{layout}-{profile}-{point}-{system}-{i}", "gate_choice": ch,
                "remote_items": (4 if ch == "distributed" else 0) if gate else "",
                "local_items": 4 if gate else "", "plan_pred_s": "", "plan_alone_s": "",
                "emulated": 1, "git_commit": "abc1234",
            })
    return out


def _write(tmp_path, rows):
    p = tmp_path / "e23.csv"
    with p.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLS, lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    return p


BASE = {"plain": 2, "pipedpeer-force": 1, "pipedpeer": 1.0, "pipedpeer-mw025x": 1.0, "pipedpeer-mw4x": 2.0}


def _get(rows_out, **k):
    hit = [r for r in rows_out if all(str(r[a]) == str(b) for a, b in k.items())]
    assert len(hit) == 1, (k, hit)
    return hit[0]


def test_per_floor_verdict(tmp_path):
    rows = _rows("A821", BASE, choice={"pipedpeer-mw4x": ["local"] * 3})
    pts, exc = ab.analyse(ag.load_e23(_write(tmp_path, rows)))
    assert exc == []
    assert _get(pts, floor=1.0)["gate_correct"] is True
    assert _get(pts, floor=0.25)["gate_correct"] is True
    f4 = _get(pts, floor=4.0)
    assert f4["gate_correct"] is False and f4["regret"] == pytest.approx(2.0)
    assert f4["distributed_share"] == 0.0 and _get(pts, floor=1.0)["distributed_share"] == 1.0


def test_point_without_ablation(tmp_path):
    rows = _rows("GT5_60", {"plain": 60, "pipedpeer-force": 20, "pipedpeer": 20})
    pts, exc = ab.analyse(ag.load_e23(_write(tmp_path, rows)))
    assert pts == [] and exc == []


def test_floor_with_two_ok_excluded(tmp_path):
    rows = _rows("A821", BASE, ok={"pipedpeer-mw4x": [1, 1, 0]})
    pts, exc = ab.analyse(ag.load_e23(_write(tmp_path, rows)))
    assert [p["floor"] for p in pts] == [0.25, 1.0]
    assert exc[0]["floor"] == 4.0 and "2 OK" in exc[0]["reason"]


def test_main_analysis_ignores_ablation(tmp_path):
    rows = _rows("A821", BASE, ok={"pipedpeer-mw4x": [0, 0, 0]})
    points, excluded = ag.analyse_points(ag.load_e23(_write(tmp_path, rows)))
    assert len(points) == 1 and excluded == []
    assert "mw4x_med" not in points[0] and points[0]["gate_correct"] is True


def test_summary_accuracy_per_floor(tmp_path):
    rows = []
    for i in range(10):
        rows += _rows(f"GT5_{i + 1}", BASE)
    rows += _rows("GT50_2", {"plain": 2, "pipedpeer-force": 1, "pipedpeer": 1.0})  # no ablation
    pts, _ = ab.analyse(ag.load_e23(_write(tmp_path, rows)))
    summ = ab.summarise(pts)
    acc = {s["floor"]: s for s in summ if s["metric"] == "accuracy"}
    assert acc[1.0]["n"] == 10 and acc[1.0]["value"] == 1.0
    assert acc[4.0]["value"] == 0.0 and acc[4.0]["ci_hi"] < 0.35
    assert acc[0.25]["ci_lo"] > 0.65


def test_layouts_apart(tmp_path):
    rows = _rows("A821", BASE) + _rows("A821", BASE, layout="regions")
    pts, _ = ab.analyse(ag.load_e23(_write(tmp_path, rows)))
    summ = ab.summarise(pts)
    assert {s["layout"] for s in summ} == {"zone", "regions"}
    assert all(s["n"] == 1 for s in summ if s["metric"] == "accuracy")


def test_end_to_end_tex(tmp_path):
    rows = []
    for prof in ("lan", "cable"):
        for w in ("GT5_2", "GT50_2", "GT500_2", "A821", "GT50_10"):
            rows += _rows(w, BASE, profile=prof)
    out, tex = tmp_path / "analysis", tmp_path / "gen"
    ab.main([str(_write(tmp_path, rows)), "--out", str(out), "--tex", str(tex)])
    for f in ("e23-ablation.csv", "e23-ablation-summary.csv", "e23-ablation-excluded.csv"):
        assert (out / f).exists(), f
    body = (tex / "gate-ablation.tex").read_text()
    assert "\\GateAblAccuracyQuarterZone" in body and "\\GateAblAccuracyFourZone" in body
    if shutil.which("pdflatex"):
        (tmp_path / "doc.tex").write_text(
            "\\documentclass{article}\n\\begin{document}\n\\input{gen/gate-ablation.tex}\n"
            "At 4x: \\GateAblAccuracyFourZone.\n\\end{document}\n")
        r = subprocess.run(["pdflatex", "-interaction=nonstopmode", "-halt-on-error", "doc.tex"],
                           cwd=tmp_path, capture_output=True, text=True)
        assert r.returncode == 0, r.stdout[-2000:]
