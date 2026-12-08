#!/usr/bin/env python3
# Port of docs/benchmarks/workloads/sweep_map.py to Ray's multiprocessing.Pool:
# E23's least-effort Ray arm (ray-pool) on the GT points, the same contrast
# w1_ray_pool.py gives E6 on W1. The import line is the whole port.
# Distributed: the Pool items, as Ray tasks (ray.util.multiprocessing.Pool).
# Local: building the items, the checksum reduction and the result line.
# Follows: https://docs.ray.io/en/latest/ray-more-libs/multiprocessing.html
# Pool() = all CPUs in the cluster (Ray's default), so BENCH_PROCS is not read.
# Original result line, byte-for-byte: SWEEP-OK items=%d seconds=%.4f checksum=%.6f
import os
import socket
import sys
import time
import zlib
from functools import partial

import ray
from ray.util.multiprocessing import Pool


def _env_int(name, default=None):
    raw = os.environ.get(name, "")
    if raw == "":
        if default is None:
            sys.exit(f"sweep_ray_pool.py: {name} is not set")
        return default
    try:
        return int(raw)
    except ValueError:
        sys.exit(f"sweep_ray_pool.py: {name} is not an integer: {raw!r}")


def work(item, iters):
    i, payload = item
    acc = 0.0
    for k in range(1, 1 + iters):
        acc += (i + k) ** 0.5
    if payload:
        acc += zlib.crc32(payload)
    return acc


if __name__ == "__main__":
    # Fail fast: ray.init retries an unreachable head for minutes.
    _host, _, _port = os.environ["RAY_ADDRESS"].rpartition(":")
    socket.create_connection((_host, int(_port)), timeout=5).close()
    ray.init(address=os.environ["RAY_ADDRESS"])
    n = _env_int("BENCH_ITEMS")
    iters = _env_int("BENCH_TASK_MS") * _env_int("BENCH_ITERS_PER_MS")
    payload_bytes = _env_int("BENCH_PAYLOAD_BYTES", 0)
    items = [(i, bytes([i % 251]) * payload_bytes if payload_bytes else b"") for i in range(n)]
    t0 = time.perf_counter()
    with Pool() as p:
        out = p.map(partial(work, iters=iters), items)
    dt = time.perf_counter() - t0
    assert len(out) == n, f"expected {n} results, got {len(out)}"
    print(f"SWEEP-OK items={n} seconds={dt:.4f} checksum={sum(out):.6f}")
