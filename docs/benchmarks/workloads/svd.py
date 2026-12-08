#!/usr/bin/env python3
"""E23's numpy point: one SVD of a BENCH_SVD_N x BENCH_SVD_N matrix.

Pipedpeer's numpy cost model decides whether moving the matrix to a peer
pays for the factorisation (numpy_ops in the shim); plain python runs it on
this machine's BLAS. There is no Ray or Dask port: E23 compares only plain,
Pipedpeer (auto) and Pipedpeer forced on this workload.

Result line, as systems.sh expects (no time in it, so the reference compares
it exactly): SVD-OK n=%d sigma=%.6f
"""
import os
import sys
import time

import numpy as np


def main():
    raw = os.environ.get("BENCH_SVD_N", "2000")
    try:
        n = int(raw)
    except ValueError:
        sys.exit(f"svd.py: BENCH_SVD_N is not an integer: {raw!r}")
    a = np.random.default_rng(0).standard_normal((n, n))
    t0 = time.perf_counter()
    s = np.linalg.svd(a, compute_uv=False)
    dt = time.perf_counter() - t0
    print(f"svd seconds={dt:.4f}", file=sys.stderr)
    print(f"SVD-OK n={n} sigma={float(s[0]):.6f}")


if __name__ == "__main__":
    main()
