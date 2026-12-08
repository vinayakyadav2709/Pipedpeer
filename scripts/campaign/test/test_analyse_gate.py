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
FEAT-H (decision conditions):
F1. first arm 9.8 at plain 10 / force 5 / warm auto 5.2: warm correct, first wrong (regret 1.96);
    state=warm 1/1, state=first 0/1 over the same point
F2. first arm with a result_ok=0 run: the point stays, first fields empty
F3. e23.csv without the load column (written before it): every row idle, an INFO line
F4. busy and idle of one workload are two points; load=busy and the paired load=idle scope;
    an idle point with no busy twin is not in load=idle; "all" holds idle steady points only
F5. unsteady profile: link=unsteady and the paired link=steady scope; not in "all"
F6. end to end with feat rows: points tex has a Load column; macros per condition scope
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


# ---- FEAT-H -----------------------------------------------------------------

def _frows(point, arms, load="idle", profile="lan", **kw):
    rows = _rows(point, arms, profile=profile, **kw)
    for r in rows:
        r["load"] = load
        r["run_id"] = f"{r['run_id']}-{profile}-{load}"
    return rows


def _analyse(tmp_path, rows):
    return ag.analyse_points(ag.load_e23(_write(tmp_path, rows, cols=COLS + ["load"])))


def _metric(summary, scope, metric="accuracy", layout="zone"):
    hit = [s for s in summary if s["layout"] == layout and s["scope"] == scope and s["metric"] == metric]
    return hit[0] if hit else None


def test_F1_first_run_arm_judged_against_the_same_ground_truth(tmp_path):
    pts, exc = _analyse(tmp_path, _frows("GT5_2", {"plain": 10, "pipedpeer-force": 5, "pipedpeer": 5.2,
                                                    "pipedpeer-first": 9.8}))
    assert not exc
    p = pts[0]
    assert p["gate_correct"] is True and p["first_correct"] is False
    assert p["first_regret"] == pytest.approx(1.96)
    s = ag.summarise(pts)
    assert (_metric(s, "state=warm")["k"], _metric(s, "state=warm")["n"]) == (1, 1)
    assert (_metric(s, "state=first")["k"], _metric(s, "state=first")["n"]) == (0, 1)
    assert _metric(s, "state=first", "regret_median")["value"] == pytest.approx(1.96)


def test_F2_failed_first_arm_keeps_the_point(tmp_path, capsys):
    rows = _frows("GT5_2", {"plain": 10, "pipedpeer-force": 5, "pipedpeer": 5.2, "pipedpeer-first": 6},
                  ok={"pipedpeer-first": [1, 0, 1]})
    pts, exc = _analyse(tmp_path, rows)
    assert not exc and len(pts) == 1
    assert pts[0].get("first_med") is None and pts[0].get("first_correct") is None
    assert "pipedpeer-first" in capsys.readouterr().err
    assert _metric(ag.summarise(pts), "state=first") is None


def test_F3_csv_without_load_column_is_idle(tmp_path, capsys):
    rows = _rows("GT5_2", {"plain": 10, "pipedpeer-force": 5, "pipedpeer": 5.2})
    loaded = ag.load_e23(_write(tmp_path, rows))
    assert {r["load"] for r in loaded} == {"idle"}
    assert "no load column" in capsys.readouterr().err


def test_F4_busy_points_apart_and_paired_scope(tmp_path):
    rows = (_frows("GT50_10", {"plain": 10, "pipedpeer-force": 5, "pipedpeer": 5.1})
            + _frows("GT50_10", {"plain": 10, "pipedpeer-force": 8, "pipedpeer": 10.5}, load="busy")
            + _frows("GT5_2", {"plain": 2, "pipedpeer-force": 3, "pipedpeer": 2.0}))
    pts, exc = _analyse(tmp_path, rows)
    assert not exc and len(pts) == 3
    s = ag.summarise(pts)
    assert (_metric(s, "load=busy")["k"], _metric(s, "load=busy")["n"]) == (0, 1)
    assert (_metric(s, "load=idle")["k"], _metric(s, "load=idle")["n"]) == (1, 1)
    assert _metric(s, "all")["n"] == 2
    assert _metric(s, "profile=lan")["n"] == 2


def test_F5_unsteady_profile_scope(tmp_path):
    rows = (_frows("GT50_10", {"plain": 10, "pipedpeer-force": 5, "pipedpeer": 5.1})
            + _frows("GT50_10", {"plain": 10, "pipedpeer-force": 12, "pipedpeer": 10.2}, profile="unsteady")
            + _frows("GT5_2", {"plain": 2, "pipedpeer-force": 3, "pipedpeer": 2.0}))
    pts, exc = _analyse(tmp_path, rows)
    assert not exc and len(pts) == 3
    s = ag.summarise(pts)
    assert (_metric(s, "link=unsteady")["k"], _metric(s, "link=unsteady")["n"]) == (1, 1)
    assert _metric(s, "link=steady")["n"] == 1
    assert _metric(s, "all")["n"] == 2
    assert _metric(s, "profile=unsteady") is None


def test_F6_end_to_end_with_feat_rows(tmp_path):
    rows = []
    for w in ("GT5_2", "GT50_2", "GT500_2"):
        rows += _frows(w, {"plain": 10, "pipedpeer-force": 5, "pipedpeer": 5.2, "pipedpeer-first": 5.3,
                           "ray": 12, "dask": 11})
        rows += _frows(w, {"plain": 10, "pipedpeer-force": 7, "pipedpeer": 7.1}, load="busy")
        rows += _frows(w, {"plain": 10, "pipedpeer-force": 9, "pipedpeer": 10}, profile="unsteady")
    src = _write(tmp_path, rows, cols=COLS + ["load"])
    out, tex = tmp_path / "out", tmp_path / "tex"
    ag.main([str(src), "--out", str(out), "--tex", str(tex)])
    head = next(l for l in (tex / "gate-points.tex").read_text().splitlines() if l.startswith("Layout"))
    assert "Load" in head
    body = [l for l in (tex / "gate-points.tex").read_text().splitlines() if "correct" in l or "wrong" in l]
    assert body and all(l.count("&") == head.count("&") for l in body)
    macros = (tex / "gate-summary.tex").read_text()
    for m in ("GateAccStateFirstZone", "GateAccStateWarmZone", "GateAccLoadBusyZone", "GateAccLinkUnsteadyZone"):
        assert "\\" + m + "}" in macros or "\\" + m + "{" in macros, m
    assert "load" in (out / "e23-points.csv").read_text().splitlines()[0].split(",")
