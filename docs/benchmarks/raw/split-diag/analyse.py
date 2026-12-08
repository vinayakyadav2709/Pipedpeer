#!/usr/bin/env python3
"""Summarise the 8:2:1 split diagnosis runs (docs/benchmarks/split-diagnosis.md).

Reads <set>/<arm>-r<k>/ directories written by the lab driver: time
("start end rc", seconds, measured inside the submitting container),
hostload, run.log, and for current builds receipt.json and steps.json.
Prints per-arm medians with 95% bootstrap CIs, a per-component breakdown and
a per-peer timeline, and writes runs.csv beside this file.

    python3 -I analyse.py            # from this directory or with its path
"""
import csv
import json
import os
import random
import re
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SETS = ["main2", "main", "headcount", "old8f09971"]  # main2 = quiet host, main = contended
B = 10000


def boot_ci(xs, seed=1):
    rnd = random.Random(seed)
    meds = sorted(statistics.median(rnd.choices(xs, k=len(xs))) for _ in range(B))
    return meds[int(0.025 * B)], meds[int(0.975 * B) - 1]


def load_run(d):
    with open(os.path.join(d, "time")) as f:
        s, e, rc = f.read().split()
    r = {"wall": float(e) - float(s), "rc": int(rc)}
    with open(os.path.join(d, "hostload")) as f:
        r["load1"] = float(f.read().split()[0])
    st = os.path.join(d, "steps.json")
    if os.path.exists(st):
        with open(st) as f:
            sj = json.load(f)
        r["total"] = sj["total_ns"] / 1e9
        r["script"] = sj["script_ns"] / 1e9
        names = sj["names"]
        steps = sj["steps"]
        scr = [x for x in steps if x["step"] == "script"]
        t0 = scr[0]["start_ns"] if scr else None
        r["env_send"] = sum(x["dur_ns"] for x in steps if x["step"] == "env_send") / 1e9
        r["env_build"] = sum(x["dur_ns"] for x in steps if x["step"] == "env_build") / 1e9
        sub = [k for k, v in names.items() if v.endswith("-1")]
        sends = [x for x in steps if x["step"] == "send" and x["machine"] in sub]
        recvs = [x for x in steps if x["step"] == "receive" and x["machine"] in sub]
        if t0 and sends:
            r["head"] = (min(x["start_ns"] for x in sends) - t0) / 1e9
            last = max(x["start_ns"] + x["dur_ns"] for x in recvs)
            r["remote_phase"] = (last - min(x["start_ns"] for x in sends)) / 1e9
            r["tail"] = (t0 + sj["script_ns"] - last) / 1e9
        peers = {}
        for x in steps:
            m = names.get(x["machine"], x["machine"])
            if x["machine"] in sub or t0 is None:
                continue
            p = peers.setdefault(m, {"first_queue": None, "first_compute": None, "last_compute": None, "compute_s": 0.0, "parts": 0})
            if x["step"] == "queue":
                p["first_queue"] = x["start_ns"] if p["first_queue"] is None else min(p["first_queue"], x["start_ns"])
            if x["step"] == "compute":
                end = x["start_ns"] + x["dur_ns"]
                p["first_compute"] = x["start_ns"] if p["first_compute"] is None else min(p["first_compute"], x["start_ns"])
                p["last_compute"] = end if p["last_compute"] is None else max(p["last_compute"], end)
                p["compute_s"] += x["dur_ns"] / 1e9
                p["parts"] += 1
        for m, p in peers.items():
            for k in ("first_queue", "first_compute", "last_compute"):
                p[k] = (p[k] - t0) / 1e9 if p[k] is not None else None
        r["peers"] = peers
    rc = os.path.join(d, "receipt.json")
    if os.path.exists(rc):
        with open(rc) as f:
            rj = json.load(f)
        r["remote_items"] = rj.get("remote_items")
        r["local_items"] = rj.get("local_items")
        r["races_lost"] = rj.get("races_lost")
        dec = rj.get("decisions") or []
        r["why"] = dec[0]["why"] if dec else ""
    with open(os.path.join(d, "run.log"), errors="replace") as f:
        log = f.read()
    m = re.search(r"using (\d+) workers, not the 1 requested", log)
    r["widened_to"] = int(m.group(1)) if m else ""
    r["ok"] = "SPLIT-OK 48" in log and r["rc"] == 0
    plans, declined = 0, 0
    with open(os.path.join(d, "daemon-1.log"), errors="replace") as f:
        for line in f:
            if "[pool] plan" in line:
                plans += 1
            if "cannot start before the rest" in line:
                declined += 1
    r["plans"], r["declined"] = plans, declined
    return r


def main():
    rows = []
    for s in SETS + sorted(x for x in os.listdir(HERE) if x.startswith("cold-")):
        sd = os.path.join(HERE, s)
        if not os.path.isdir(sd):
            continue
        for run in sorted(os.listdir(sd)):
            m = re.fullmatch(r"(.+)-r(\d+)", run)
            if not m:
                continue
            r = load_run(os.path.join(sd, run))
            r.update(set="cold" if s.startswith("cold-") else s, arm=m.group(1), round=int(m.group(2)) if not s.startswith("cold-") else int(s[5:]))
            rows.append(r)
    keys = ["set", "arm", "round", "ok", "rc", "wall", "load1", "total", "script", "env_build", "env_send", "head",
            "remote_phase", "tail", "remote_items", "local_items", "races_lost", "plans", "declined", "widened_to", "why"]
    with open(os.path.join(HERE, "runs.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, keys, extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: (round(r[k], 3) if isinstance(r.get(k), float) else r.get(k, "")) for k in keys})
    failed = [r for r in rows if not r["ok"]]
    for r in failed:
        print("excluded (failed run): %s %s r%d rc=%d" % (r["set"], r["arm"], r["round"], r["rc"]), file=sys.stderr)
    print("| set | arm | n | median wall s | 95% CI | min | max | median host load |")
    print("|---|---|---|---|---|---|---|---|")
    groups = {}
    for r in rows:
        if r["ok"]:
            groups.setdefault((r["set"], r["arm"]), []).append(r)
    for (s, a), rs in groups.items():
        xs = [r["wall"] for r in rs]
        lo, hi = boot_ci(xs)
        print("| %s | %s | %d | %.2f | %.2f-%.2f | %.2f | %.2f | %.1f |" % (
            s, a, len(xs), statistics.median(xs), lo, hi, min(xs), max(xs), statistics.median(r["load1"] for r in rs)))
    print()
    print("| set | arm | wall | total | script | env_send | head | remote phase | tail | remote items | plans | 1-CPU peer declined |")
    print("|---|---|---|---|---|---|---|---|---|---|---|---|")
    for (s, a), rs in groups.items():
        if "script" not in rs[0]:
            continue
        def med(k):
            v = [r[k] for r in rs if isinstance(r.get(k), (int, float))]
            return statistics.median(v) if v else float("nan")
        print("| %s | %s | %.2f | %.2f | %.2f | %.3f | %.2f | %.2f | %.2f | %.0f | %.0f | %.0f |" % (
            s, a, med("wall"), med("total"), med("script"), med("env_send"), med("head"), med("remote_phase"),
            med("tail"), med("remote_items"), med("plans"), med("declined")))
    print()
    print("| set | arm | peer | parts | compute s | first queue | first compute | last compute |  (seconds from script start, medians)")
    print("|---|---|---|---|---|---|---|---|")
    for (s, a), rs in groups.items():
        if "peers" not in rs[0]:
            continue
        names = sorted({m for r in rs for m in r["peers"]})
        for m in names:
            ps = [r["peers"][m] for r in rs if m in r["peers"]]
            def med(k):
                v = [p[k] for p in ps if p[k] is not None]
                return statistics.median(v) if v else float("nan")
            print("| %s | %s | %s (%d/%d runs) | %.0f | %.2f | %.2f | %.2f | %.2f |" % (
                s, a, m, len(ps), len(rs), med("parts"), med("compute_s"), med("first_queue"), med("first_compute"), med("last_compute")))


if __name__ == "__main__":
    main()
