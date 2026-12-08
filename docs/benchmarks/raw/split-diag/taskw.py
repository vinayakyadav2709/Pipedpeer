import time
from multiprocessing import Pool

def work(i):
    t = 0
    for _ in range(1500000):
        t += 1
    return t

if __name__ == "__main__":
    with Pool(int(__import__("sys").argv[1])) as p:
        out = p.map(work, range(48))
    print("SPLIT-OK", len(out))
