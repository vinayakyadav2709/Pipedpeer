#!/usr/bin/env python3
"""Per-run overhead arms of docs/benchmarks/run-overhead.md, one JSON line per run.

Generalised from docs/benchmarks/raw/run-overhead/meas.py (the lab-emu
harness) for the campaign's PCs: paths come from flags, commands are argv
lists, and a missing daemon leaves daemon_cpu null instead of failing.

Arms, each a whole command run in --workdir with its wall time taken here:
  plain  --plain-python task.py (the job environment's own python)
  local  pipedpeer run -e PIPEDPEER_SHIM=0 task.py (pipedpeer, nothing intercepted)
  auto   pipedpeer run -e PIPEDPEER_RESPECT_POOL_SIZE=1 task.py
  force  the same with --distribute force
A record: arm, tag, round, rc, wall, client_cpu (children's utime + stime),
daemon_cpu (the local daemon's utime + stime over the run; null when no
"pipedpeer __daemon__" process is found), and for the pipedpeer arms total,
script, env_build, env_send and job from the new job's steps.json.

usage: overhead_meas.py [--rounds R] [--tag T] [--workdir D] [--plain-python P]
                        [--jobs DIR] [--log FILE] [--daemon-match ARG] ARM...
"""
import argparse
import json
import os
import resource
import subprocess
import sys
import time

PP = ["pipedpeer", "run"]


def arms(py):
    return {
        "plain": [py, "task.py"],
        "local": PP + ["-e", "PIPEDPEER_SHIM=0", "task.py"],
        "auto": PP + ["-e", "PIPEDPEER_RESPECT_POOL_SIZE=1", "task.py"],
        "force": PP + ["-e", "PIPEDPEER_RESPECT_POOL_SIZE=1", "--distribute", "force", "task.py"],
    }


DAEMON = "__daemon__"


def dpid():
    """The pid of the local daemon: argv[0] is pipedpeer, argv[1] DAEMON."""
    for p in os.listdir("/proc"):
        if not p.isdigit():
            continue
        try:
            with open(f"/proc/{p}/cmdline", "rb") as fh:
                argv = fh.read().split(b"\0")
        except OSError:
            continue
        if len(argv) > 1 and os.path.basename(argv[0]) == b"pipedpeer" and argv[1] == DAEMON.encode():
            return p
    return None


def ticks(p):
    if p is None:
        return None
    try:
        with open(f"/proc/{p}/stat") as fh:
            f = fh.read().rsplit(")", 1)[1].split()
    except OSError as e:
        print(f"WARN: daemon {p} stat unreadable: {e}", file=sys.stderr)
        return None
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


def latest_job(jobs):
    try:
        js = [os.path.join(jobs, d) for d in os.listdir(jobs)]
    except FileNotFoundError:
        return None
    return max(js, key=os.path.getmtime) if js else None


def one(arm, cmd, workdir, jobs, out):
    d = dpid()
    d0 = ticks(d)
    before = latest_job(jobs)
    c0 = resource.getrusage(resource.RUSAGE_CHILDREN)
    t0 = time.monotonic()
    rc = subprocess.call(cmd, stdout=out, stderr=subprocess.STDOUT, cwd=workdir)
    wall = time.monotonic() - t0
    c1 = resource.getrusage(resource.RUSAGE_CHILDREN)
    d1 = ticks(d) if d is not None and dpid() == d else None
    rec = {"arm": arm, "rc": rc, "wall": round(wall, 3),
           "client_cpu": round((c1.ru_utime + c1.ru_stime) - (c0.ru_utime + c0.ru_stime), 3),
           "daemon_cpu": None if d0 is None or d1 is None else round(d1 - d0, 2)}
    if arm != "plain":
        j = latest_job(jobs)
        if j and j != before:
            try:
                with open(os.path.join(j, "steps.json")) as fh:
                    s = json.load(fh)
                rec["total"] = round(s["total_ns"] / 1e9, 3)
                rec["script"] = round(s["script_ns"] / 1e9, 3)
                for st in s.get("steps") or []:
                    if st.get("step") in ("env_build", "env_send"):
                        rec[st["step"]] = round(rec.get(st["step"], 0) + st["dur_ns"] / 1e9, 3)
                rec["job"] = os.path.basename(j)
            except (OSError, ValueError, KeyError) as e:
                print(f"WARN: steps.json unreadable in {j}: {e}", file=sys.stderr)
        else:
            print(f"WARN: {arm}: no new job dir in {jobs}; no step times", file=sys.stderr)
    return rec


def main():
    global DAEMON
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--rounds", type=int, default=1)
    ap.add_argument("--tag", default="run")
    ap.add_argument("--workdir", default=".")
    ap.add_argument("--plain-python", default=sys.executable)
    ap.add_argument("--jobs", default=os.path.join(
        os.environ.get("XDG_DATA_HOME") or os.path.expanduser("~/.local/share"), "pipedpeer", "jobs"))
    ap.add_argument("--log", default=None, help="the commands' output (default WORKDIR/run.log)")
    ap.add_argument("--daemon-match", default=DAEMON, help="the daemon's first argument (pipedpeer __daemon__)")
    ap.add_argument("arms", nargs="+", choices=["plain", "local", "auto", "force"])
    a = ap.parse_args()
    DAEMON = a.daemon_match
    cmds = arms(a.plain_python)
    if dpid() is None:
        print("WARN: no pipedpeer daemon process found: daemon_cpu is null", file=sys.stderr)
    with open(a.log or os.path.join(a.workdir, "run.log"), "a") as out:
        for r in range(1, a.rounds + 1):
            for arm in a.arms:
                rec = one(arm, cmds[arm], a.workdir, a.jobs, out)
                rec["round"] = r
                rec["tag"] = a.tag
                print(json.dumps(rec), flush=True)


if __name__ == "__main__":
    main()
