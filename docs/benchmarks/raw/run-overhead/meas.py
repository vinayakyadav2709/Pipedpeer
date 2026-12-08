import json, os, resource, subprocess, sys, time
PY = "/nix/store/g9j1gfh2xp5c3r29saidh8m0xagvkxfr-python3-3.14.7-env/bin/python3"
RUN = "/nix/store/w6cjl84hmjmqkw6hsva72i26kmk909jc-run/bin/run"
J = "/var/lib/pipedpeer/pipedpeer/jobs"
ARMS = {
  "plain": PY + " task.py",
  "wrap": RUN + " task.py",
  "noshim": "pipedpeer run -e PIPEDPEER_SHIM=0 task.py",
  "local": "pipedpeer run -e PIPEDPEER_SHIM=0 task.py",
  "auto": "pipedpeer run -e PIPEDPEER_RESPECT_POOL_SIZE=1 task.py",
  "force": "pipedpeer run -e PIPEDPEER_RESPECT_POOL_SIZE=1 --distribute force task.py",
}
def dpid():
    for p in os.listdir("/proc"):
        if p.isdigit():
            try:
                c = open(f"/proc/{p}/cmdline","rb").read().replace(b"\0", b" ").decode()
            except OSError:
                continue
            if "pipedpeer __daemon__" in c:
                return p
def ticks(p):
    f = open(f"/proc/{p}/stat").read().rsplit(")",1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")
def latest_job():
    js = [os.path.join(J, d) for d in os.listdir(J)]
    return max(js, key=os.path.getmtime) if js else None
def one(arm, out):
    cmd = ARMS.get(arm, arm)
    d = dpid(); d0 = ticks(d)
    before = latest_job()
    c0 = resource.getrusage(resource.RUSAGE_CHILDREN)
    t0 = time.monotonic()
    rc = subprocess.call(cmd, shell=True, stdout=out, stderr=subprocess.STDOUT, cwd="/root/sd")
    wall = time.monotonic() - t0
    c1 = resource.getrusage(resource.RUSAGE_CHILDREN)
    d1 = ticks(dpid()) if dpid() == d else float("nan")
    rec = dict(arm=arm, rc=rc, wall=round(wall,3), client_cpu=round((c1.ru_utime+c1.ru_stime)-(c0.ru_utime+c0.ru_stime),3), daemon_cpu=round(d1-d0,2))
    if not arm in ("plain","wrap"):
        j = latest_job()
        if j and j != before:
            try:
                s = json.load(open(os.path.join(j, "steps.json")))
                rec["total"] = round(s["total_ns"]/1e9,3); rec["script"] = round(s["script_ns"]/1e9,3)
                for st in s["steps"]:
                    if st["step"] in ("env_build","env_send"):
                        rec[st["step"]] = round(rec.get(st["step"],0) + st["dur_ns"]/1e9, 3)
                rec["job"] = os.path.basename(j)
            except Exception as e:
                print("WARN: steps.json unreadable in", j, e, file=sys.stderr)
    return rec
if __name__ == "__main__":
    rounds = int(sys.argv[1]); tag = sys.argv[2]; arms = sys.argv[3:]
    with open("/root/sd/run.log", "w") as out:
        for r in range(1, rounds+1):
            for a in arms:
                rec = one(a, out); rec["round"] = r; rec["tag"] = tag
                print(json.dumps(rec), flush=True)
