# Interception start-up cost

Wall time of a whole `python3` run, taken by the parent with `perf_counter`,
with and without the shim. Each condition ran 5 discarded warm-up runs, then 40 measured runs,
interleaved in a shuffled order per round. Medians carry 95% percentile
bootstrap intervals (10,000 resamples); a ratio is a ratio of medians with a
two-sample bootstrap interval.

- **Host:** AMD Ryzen 7 5800H with Radeon Graphics, 16 threads, Linux-7.3.8-300.fc45.x86_64-x86_64-with-glibc2.44.
- **Python:** 3.15.2 (`/usr/bin/python3`).
- **PipedPeer:** commit `8fd2169`, shim from git HEAD.
- **Date:** 2026-12-09T01:35:09+05:30.
- **Rerun:** `python3 bench/interception-startup/run.py --repeat 40 --warmup 5`; raw samples in `docs/benchmarks/raw/interception-startup.json`.

| Question | Without (s) | 95% CI | With (s) | 95% CI | Ratio | 95% CI |
|---|---|---|---|---|---|---|
| Start-up, no cluster | 0.108 | [0.107, 0.109] | 0.162 | [0.159, 0.166] | 1.51x | [1.48, 1.54] |
| Declined 16-item map | 0.127 | [0.124, 0.129] | 0.171 | [0.170, 0.174] | 1.35x | [1.33, 1.39] |
| Patching at start-up | 0.108 | [0.107, 0.109] | 0.834 | [0.812, 0.865] | 7.73x | [7.52, 8.05] |

- Patching at start-up against patching on first import: 5.13x [4.95, 5.36].
- A declined map costs 0.045 s more than the same run with `PIPEDPEER_SHIM=0` (difference of medians).

## Conditions

- **Start-up:** a 200-item `multiprocessing.Pool(2).map` of a trivial
  function (the job of `scripts/bench-shim-d2.sh`). Without: plain `python3`.
  With: the shim on `PYTHONPATH`, `PIPEDPEER_SHIM=1`, no daemon URL, so the
  map stays local by construction.
- **Declined map:** `docs/benchmarks/workloads/pool_idle.py`, 16 items of
  ~0.1 ms on 8 processes. The shim is told a three-node cluster exists
  (`PIPEDPEER_CLOSURE_NODES=3`, a daemon URL nobody listens on), so it runs
  its measuring head and the dispatch-floor decision. Every run's receipt
  must show `dispatched_items` 0 and a priced `pool.map` decision under the
  floor, or the benchmark fails. Without: the same `PYTHONPATH` with `PIPEDPEER_SHIM=0`.
  This isolates the interpreter-side cost; it leaves out `pipedpeer run`, the
  closure build and the lab worker, which the whole-job figure in
  `RESULTS.md` R3 includes.
- **Patching at start-up:** the start-up job with a `sitecustomize` that
  runs the shim and then imports numpy, pandas when the interpreter starts, which
  fires their deferred patches at once, as the earlier eager design did. Not installed for this interpreter, so not imported: torch, joblib; the earlier design's 20x also loaded those.
