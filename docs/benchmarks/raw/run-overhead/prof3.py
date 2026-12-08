import urllib.request, threading, subprocess, time, sys, os
def dpid():
    for p in os.listdir("/proc"):
        if p.isdigit():
            try: c = open(f"/proc/{p}/cmdline","rb").read()
            except OSError: continue
            if b"__daemon__" in c: return p
def ticks(p):
    f = open(f"/proc/{p}/stat").read().rsplit(")",1)[1].split()
    return int(f[11])/100, int(f[12])/100
d = dpid()
for i in range(int(sys.argv[3])):
    res = {}
    def grab():
        res["p"] = urllib.request.urlopen("http://127.0.0.1:6060/debug/pprof/profile?seconds=9", timeout=30).read()
    th = threading.Thread(target=grab); th.start(); time.sleep(0.3)
    a = ticks(d)
    subprocess.call(sys.argv[1], shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, cwd="/root/sd")
    b = ticks(d)
    th.join()
    open(sys.argv[2] + str(i),"wb").write(res["p"])
    print("run", i, "utime %.2f stime %.2f" % (b[0]-a[0], b[1]-a[1]), flush=True)
