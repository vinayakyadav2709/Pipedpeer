# Baseline fairness: how the Ray and Dask ports are written

The Ray and Dask baselines in `docs/benchmarks/workloads/baselines/` are
rewrites of the campaign workloads in each framework's own idiom: the code a
competent user writes by following the framework's documentation, with the
code changes that framework needs. There is one version per workload, chosen
once by the rules below, never tuned per sweep point. Each port prints the
original's result line byte for byte (the regexes of `scripts/campaign/systems.sh`),
so the runner judges every system by the same output.

## Versions

Ray and Dask are not pinned in the repository: `scripts/campaign/pins.sh`
resolves `ray[default]` and `dask[distributed]` once per campaign
(`_resolve_pin`, pins.sh:235-247), writes them as `==` pins to
`$LAB/requirements.txt` (pins.sh:265-272), and every lab machine installs that
file (`venv.sh`), so all machines of one campaign run the same versions; the
lab's `versions.csv` records them. The port tests below ran with Ray 2.52.1,
Dask/distributed 2026.11.0, joblib 1.6.0, scikit-learn 1.9.1, pandas 3.1.2 on
Python 3.11.

## Rules

| Rule | What the port does | Source |
|---|---|---|
| R1 task size | Items whose run time is a parameter of the workload (the sweep family) are batched `batch = max(1, ceil(100 / task_ms))` items per task, so each task runs at least about 100 ms. | Dask: "The scheduler adds about one millisecond of overhead per task ... If your functions run faster than 100ms or so, then you might not see any speedup" (https://distributed.dask.org/en/stable/efficiency.html, "Use larger tasks"). Ray: per-task overhead 0.47 ms; the guide's fix batches 0.1 ms calls into 100 ms tasks (https://docs.ray.io/en/latest/ray-core/tips-for-first-time.html, Tip 2) and names batching as the remedy (https://docs.ray.io/en/latest/ray-core/patterns/too-fine-grained-tasks.html). |
| R2 waiting | Ray ports submit every task first and call `ray.get` once on the list; Dask ports `client.gather(client.map(...))`. | https://docs.ray.io/en/latest/ray-core/patterns/ray-get-loop.html; https://docs.dask.org/en/stable/scheduling.html |
| R3 data on the driver | Ray: an argument over 100 KB goes to the object store by itself; `ray.put` is only needed when the same large argument goes to many tasks, which no port does (each sweep payload is a distinct object sent to one task). Dask: data the driver holds is sent with `client.scatter` and the tasks get futures, so it does not travel inside the task graph. | https://docs.ray.io/en/latest/ray-core/patterns/pass-large-arg-by-value.html; https://distributed.dask.org/en/stable/locality.html ("Data Scatter") |
| R4 GIL-bound Python | Dask workers run one thread each, one worker per core (`dask worker ... --nworkers <cores> --nthreads 1`, scripts/campaign/cluster.sh:637); Ray schedules one task per CPU (`num_cpus=1` default) with `--num-cpus` set from the machine's cgroup quota (cluster.sh:396-410). | https://distributed.dask.org/en/stable/efficiency.html ("Adjust between Threads and Processes"); https://docs.ray.io/en/latest/ray-core/tasks.html |
| R5 joblib | Ray: `register_ray()` then `with parallel_backend("ray")` around the unchanged joblib/scikit-learn call. Dask: a `Client`, then `with parallel_backend("dask")`. | https://docs.ray.io/en/latest/ray-more-libs/joblib.html; https://joblib.readthedocs.io/en/stable/auto_examples/parallel/distributed_backend_simple.html; https://ml.dask.org/joblib.html |
| R6 in-memory frames and arrays | A pandas frame or numpy array that fits in one machine's RAM stays plain pandas/numpy on the driver, in both ports. | Dask: "For data that fits into RAM, pandas can often be faster and easier to use than Dask DataFrame" (https://docs.dask.org/en/stable/dataframe-best-practices.html, "Use pandas"). Ray documents no distributed path for a single in-memory frame. |
| R7 task identity | `client.map` keeps its default `pure=True`: every mapped argument is distinct (an index or a distinct batch), so no two tasks share a key and nothing is deduplicated. | https://distributed.dask.org/en/stable/api.html#distributed.Client.map |

W1 is not batched. Its item time is not a parameter (about 40 ms on the lab
machines, by pool_map.py's own comment, and machine-dependent), so R1 cannot
size it without a measurement per run, which would be per-point tuning. At
about 40 ms an item is 80 times Ray's measured per-task overhead and 40 times
Dask's, so the overhead the documents warn about is at most about 2.5 %;
batching the 48 items by three would cap the run at 16 tasks, fewer than the
cores of the larger lab configurations.

## Ports

| Port | Original | Distributed | Rules | Docs followed | Changed in this audit |
|---|---|---|---|---|---|
| w1_ray.py | pool_map.py (W1) | each item a `@ray.remote` task | R2, R4 | https://docs.ray.io/en/latest/ray-core/tasks.html | docs URL (old path returned 404) |
| w1_ray_pool.py | pool_map.py (W1) | `ray.util.multiprocessing.Pool().map` (E6's labelled Pool arm) | R4 | https://docs.ray.io/en/latest/ray-more-libs/multiprocessing.html | none |
| sweep_ray_pool.py | sweep_map.py (E23 GT points) | `ray.util.multiprocessing.Pool().map` over the unchanged items, no batching (E23's labelled least-effort Ray arm) | R4 | https://docs.ray.io/en/latest/ray-more-libs/multiprocessing.html | new for E23 |
| w1_dask.py | pool_map.py (W1) | `client.map` per item | R2, R4, R7 | https://docs.dask.org/en/stable/scheduling.html | none |
| w2_ray.py | pipedpeer-demo/cpu.py (W2) | score items as tasks; Mandelbrot tiles via joblib on Ray; SVD and pandas local | R2, R5, R6 | https://docs.ray.io/en/latest/ray-core/tasks.html; https://docs.ray.io/en/latest/ray-more-libs/joblib.html | docs URL (old path returned 404) |
| w2_dask.py | pipedpeer-demo/cpu.py (W2) | score items via `client.map`; tiles via joblib on Dask; SVD and pandas local | R2, R4, R5, R6, R7 | https://docs.dask.org/en/stable/scheduling.html; https://docs.dask.org/en/stable/dataframe-best-practices.html; joblib distributed example | pandas groupby back to plain pandas: it ran `dd.from_pandas(npartitions=2)` on a 3 M-row frame that fits in RAM, against R6 and unlike the Ray port |
| w3_ray.py | w3_rf.py (W3) | the `n_jobs=-1` forest fit through joblib on Ray | R5 | https://docs.ray.io/en/latest/ray-more-libs/joblib.html | none |
| w3_dask.py | w3_rf.py (W3) | the same fit through joblib on Dask | R3, R5 | joblib distributed example; https://ml.dask.org/joblib.html | docs URL (was the Dask home page); header now says joblib scatters X/y itself |
| sweep_ray.py | sweep_map.py (TS*, DS*, SB, EL) | batches of items as tasks | R1, R2, R3 | the two Ray pages of R1 | docs URL (moved page) and the R1 source stated |
| sweep_dask.py | sweep_map.py (TS*, DS*, SB, EL) | batches via `client.map`; payload batches scattered first | R1, R2, R3, R4 | https://distributed.dask.org/en/stable/efficiency.html; https://distributed.dask.org/en/stable/locality.html | payload batches now go out with one `client.scatter` inside the timed region (they were embedded in the task graph, up to 64 x 20 MB for DS20M, over the threshold at which distributed warns "Sending large graph" and suggests futures, `distributed.admin.large-graph-warning-threshold`, 10 MB) |
| idle_ray.py, idle_dask.py | pool_idle.py (idle) | one task per ~0.1 ms item, unbatched | R2 | Ray tasks page; Dask scheduling page | none; idle runs only on PipedPeer (E7, experiments.tsv:21), so these ports enter no comparison |
| noop_ray.py, noop_dask.py | noop_map.py (E15) | one task per no-op call, unbatched on purpose | R2 | Ray tasks page; Dask scheduling page | none; a microbenchmark of raw per-task cost, labelled as such, not used for the speed claim |
| lat_ray.py, lat_dask.py | lat_map.py (E16) | one task per call, each awaited before the next | — | Ray tasks page; Dask scheduling page | none; measures round-trip latency, so the wait in the loop is the measurement |
| trivial_ray.py, trivial_dask.py | trivial.py | one no-op task | — | https://docs.ray.io/en/latest/ray-core/walkthrough.html; https://distributed.dask.org/en/stable/quickstart.html | none |

The plain-ssh ports (`*_ssh*.{py,sh}`) and `t1_torchrun.*` are not Ray or
Dask and are outside this audit.

## Costs the idiom leaves in

- Neither joblib port moves the W3 training arrays by hand, and neither needs
  to: Ray's joblib backend puts each distinct argument into the object store
  once through its pool's registry (`ray_put_if_needed`,
  `ray/util/multiprocessing/pool.py`, Ray 2.52.1), and joblib's Dask backend
  scatters each distinct large argument once (`joblib/_dask.py`, "Automatically
  scatter large objects").
- The sweep payloads are built on the driver so that their transfer is part of
  what is measured. Dask's best practices prefer workers to load their own
  data (https://docs.dask.org/en/stable/best-practices.html); scattering is the
  documented path for data that is already on the driver.
- `client.scatter` places the batches round-robin over the workers before any
  task runs (locality page), so the Dask sweep starts from that placement and
  work stealing rebalances it; Ray pulls each argument when its task is
  scheduled.

## Verification

- `scripts/campaign/test/test_baseline_fairness.py` (pytest): stub Ray and Dask
  that record each call and run the work eagerly. Rows: 2000 items of 5 ms
  become 100 tasks of 20 items in both sweep ports, one `ray.get`, checksum equal
  to sweep_map.py; each Ray payload goes to exactly one task; the Dask payload
  batches are scattered once, before `map`, and the map receives only futures;
  no scatter without a payload; the W1 ports at one machine print pool_map.py's
  line; the W2 Dask port imports no `dask.dataframe`; joblib backends are set
  up before use; no `ray.get` inside a loop outside the latency port; this file
  names every port and every port header cites a docs page.
- `scripts/campaign/test/ports_test.sh`: the same ports against a real local
  Ray head and Dask scheduler with two workers; each row compares the port's
  result line with the original's.
