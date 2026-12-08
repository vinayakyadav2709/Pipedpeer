import time, os
T0 = time.time()
def _since_exec():
    st = open("/proc/self/stat").read().rsplit(")",1)[1].split()
    start = int(st[19]) / os.sysconf("SC_CLK_TCK")
    up = float(open("/proc/uptime").read().split()[0])
    return up - start
SINCE = _since_exec()
from multiprocessing import Pool

def work(i):
    t = 0
    for _ in range(1500000):
        t += 1
    return t

if __name__ == "__main__":
    a = time.perf_counter()
    with Pool(1) as p:
        b = time.perf_counter()
        out = p.map(work, range(48))
        c = time.perf_counter()
    d = time.perf_counter()
    import sys
    print("TIMING since_exec=%.3f pool_start=%.3f map=%.3f close=%.3f startmethod=%s cpus=%s" % (SINCE, b-a, c-b, d-c, __import__("multiprocessing").get_start_method(), os.sched_getaffinity(0).__len__()), file=sys.stderr)
    print("SPLIT-OK", len(out))
