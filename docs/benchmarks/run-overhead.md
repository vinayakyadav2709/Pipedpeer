# Per-run overhead: the first run after a restart, and a run with nothing intercepted

All numbers on this page come from the emulated lab: containers on one host,
labelled **emulated**.

Two costs from the 8:2:1 diagnosis ([split-diagnosis.md](split-diagnosis.md), H3 and
H5) were measured step by step, their causes found and fixed:

| Cost | Cause | Fix | Before | After |
|---|---|---|---|---|
| First run after a daemon restart, forced split | The upload waited for a full peer-poll cycle, whose LAN discovery listens for a fixed 1 s | Ask the peers the node store already names first; full poll only if none answer | 2.63 s (`env_send` 1.06 s) | 1.70 s (`env_send` 0.04 s) |
| `pipedpeer run` with nothing intercepted vs plain Python (paired, n = 20) | Peak-memory sampling read every `/proc/<n>/stat` on the machine once per process in the job, twice a second, on the submitter's only CPU | Read the job's process tree from `/proc/<pid>/task/<tid>/children` | +0.51 s [0.24-0.72] | +0.14 s [0.04-0.35] |

The rest of the local overhead is a fixed pipeline of about 0.1 s (client, workspace
upload, job start, sandbox), plus about 0.1 s of daemon CPU while the job runs. It is
described under "What remains".

## Setup

- Lab: `LAB_NAME=perf1 LAB_MEM=1g LAB_CPUS="1 8 2 1" scripts/lab-emu.sh up 4`, with
  the `lan` profile. Container 1 has 1 CPU and submits. This is the split-diagnosis
  lab, except that each container gets 1 GB instead of 1.5 GB, because the host had
  too little free memory for 1.5 GB.
- Workload: the split-diagnosis `task.py`, 48 items of a 1.5 M-step Python loop on
  `Pool(1)`, with an empty `.pipedpeerignore`.
- Binaries: both built from this tree with `CGO_ENABLED=0 go build`. One is from
  before the fix (sha256 `09f4fd20…`), the other has the fix (`8d72daaa…`). The
  lab binary is a bind mount. To swap it: stop every daemon, copy the new binary
  over the mounted file, start the daemons, wait 15 s, then do one warm-up run that
  is not recorded.
- Arms. Wall time is measured inside the submitting container around the command
  (`meas.py`). The same script records the daemon's own CPU time (utime + stime from
  `/proc`) and the run record's `total`, `script` and `env_send` from `steps.json`.
  - `plain`: the job environment's own `python3 task.py`.
  - `local-only`: `pipedpeer run -e PIPEDPEER_SHIM=0 task.py` (pipedpeer, nothing
    intercepted: the H5 arm).
  - `warm forced`: `pipedpeer run -e PIPEDPEER_RESPECT_POOL_SIZE=1 --distribute force task.py`.
  - `auto`: the same without `--distribute force`.
  - `cold forced`: every daemon restarted (`pipedpeer stop; pipedpeer start` in each
    container), then one `warm forced` command at once. Repeated 10 times, 4 s apart.
- Set 1 runs 10 interleaved rounds of plain, local-only, warm forced and auto, then
  10 cold runs, for each binary. Set 2 repeats plain and local-only, 10 interleaved
  rounds per binary. Host load was 1.5-3.2 during the runs. Other sessions shared
  the host, so absolute times move between sets (plain: 2.64, 2.78, 2.98, 2.89 s), and
  the local-only cost is reported as a paired difference within each round.
- Medians carry 95% percentile-bootstrap intervals (10,000 resamples).

## Results

| Arm | Binary | n | Median wall s | 95% CI | Min | Max | env_send s | script s | Daemon CPU s |
|---|---|---|---|---|---|---|---|---|---|
| plain | before | 20 | 2.90 | 2.59-2.99 | 2.45 | 3.60 | | | 0.01 |
| plain | after | 20 | 2.81 | 2.69-2.94 | 2.60 | 3.14 | | | 0.01 |
| local-only | before | 20 | 3.29 | 3.22-3.64 | 3.00 | 4.12 | 0.04 | 3.16 | 0.39 |
| local-only | after | 20 | 3.00 | 2.92-3.11 | 2.78 | 3.65 | 0.05 | 2.89 | 0.15 |
| warm forced | before | 10 | 1.55 | 1.42-1.60 | 1.38 | 1.66 | 0.043 | 1.41 | 0.26 |
| warm forced | after | 10 | 1.49 | 1.41-1.58 | 1.29 | 1.84 | 0.049 | 1.34 | 0.22 |
| auto | before | 10 | 1.56 | 1.47-1.77 | 1.37 | 1.92 | 0.036 | 1.42 | 0.26 |
| auto | after | 10 | 1.41 | 1.36-1.52 | 1.29 | 1.73 | 0.038 | 1.27 | 0.18 |
| cold forced | before | 10 | 2.63 | 2.55-2.87 | 2.42 | 3.17 | 1.056 | 1.50 | 0.45 |
| cold forced | after | 10 | 1.70 | 1.51-1.73 | 1.48 | 1.88 | 0.041 | 1.45 | 0.35 |

local-only minus plain, paired by round (n = 20, sets 1 and 2): **before +0.51 s
[0.24-0.72], after +0.14 s [0.04-0.35]**. Per set, before and after: set 1 +0.46 and
+0.27 s, set 2 +0.61 and +0.08 s.

The cold forced run now costs about what a warm one does. Its median is still
0.2 s above the warm median (1.70 against 1.49 s), and its CI overlaps the warm
one. A timestamped single pair (cold 1.62 s, warm 1.56 s) puts the remainder in the
pool phase: `script` is 1.45 against 1.34 s, the cost of the first contact with
just-restarted peers. It is not in the upload.

## Cause 1: the first run after a restart (H3)

| Restarted, then the run (forced split) | env_send s |
|---|---|
| every daemon, run at once | 1.063, 1.085, 1.062 |
| every daemon, run 5 s later | 0.058 |
| every daemon, run 20 s later | 0.034 |
| only the submitter's daemon, run at once | 1.060, 1.060 |
| only the three peers, run at once | 0.037 |
| none (warm) | 0.033-0.036 |

So the cost belongs to the submitter's daemon in its first second. It is a constant
1.06 s, it is independent of the peers, and it does not depend on what they hold. The
upload handler (`execupload.go`) hands the closure to the peers before it answers.
`broadcastClosure` (`serverclosure.go`) found the in-memory peer list empty while the
poller's first cycle was still running. It then ran a whole cycle, `pollAllNodes`,
synchronously. That cycle's first step is LAN discovery (`discovery.Discover`),
which listens for replies for a fixed second (`daemon_cmd.go`) before it checks a
single known peer. The node store on disk already named every peer from the last
run.

Nothing about which peers hold which closure was lost on restart. Holdings are not
cached: every upload asks each peer (`/v1/store?runnable=1`), at about 1 ms each on
this lab.

**Fix** (`nodespeers.go`, `serverclosure.go`): `pollKnownNodes` checks the peers
the node store names, without discovery, and adds the ones that answer to the live
peer list. It never replaces an entry the full cycle wrote. Two places use it:

- `broadcastClosure`, when the first cycle has not finished. The full synchronous
  cycle, with discovery, runs only when no known peer answers. A fresh install, or
  a cluster whose known peers are all gone, behaves as before.
- The poller at start, before its first full cycle. A run submitted in the first
  second finds the peers for its pool chunks as well.

The fix holds no state across restarts, and it does not change the wire. A peer that
lost its store is still asked and still sent the closure (case R2 below).

## Cause 2: a run with nothing intercepted (H5)

Decomposition before the fix (set `decomp-before`, 10 rounds, and single runs):

- Fixed pipeline. An empty script costs 0.09-0.14 s through `pipedpeer run` against
  0.02 s with plain Python. That figure includes `env_build` 0.009 s, `env_send`
  0.033 s, the job start and the sandbox (`script` 0.036 s for `pass`, against
  0.018 s for the bare interpreter), and the client. The closure is not rebuilt,
  re-hashed or re-sent, and the run calls no nix evaluation. The trivial
  `bin/run` wrapper (`exec python3 "$@"`) adds nothing measurable.
- While the job runs, the 1-CPU submitter ran more than the job. The container's
  cgroup `cpu.stat` showed 3.3-3.7 CPU-s of usage per local-only run, against
  2.5-2.6 for plain. Python's own map phase took 2.8-3.5 s under pipedpeer against
  2.46 s plain (`taskt.py`). The extra CPU was the daemon: 0.29-0.58 s per run, and
  0.14-0.6 s during a 6 s `time.sleep` job, rising with host load.
- A CPU profile of the daemon during the job (`daemon-sleepjob-before.pprof`) puts
  83% of it in `peakMemTracker.treeMem`, inside gopsutil's `Process.Children`. That
  function globs and reads every `/proc/<n>/stat` on the machine once for each
  process in the job's tree, and the tracker samples every 500 ms. The tracker
  reads the job's cgroup `memory.stat` instead when the job has a cgroup of its own.
  In this lab, as in any container whose cgroup is "domain threaded" or any machine
  without a delegated cgroup, it walks `/proc`.

**Fix** (`peakmem.go`, `peakmem_linux.go`, `peakmem_other.go`): on Linux, the tree
comes from `/proc/<pid>/task/<tid>/children`, one small read per thread in the job.
A kernel without those files gets one `/proc` scan per sample, logged once. Other
systems keep the gopsutil walk. The memory measured (PSS per process) is unchanged.
After the fix, the daemon's CPU during a local-only run fell from 0.39 to 0.15 s
(medians, n = 20), and the profile (`daemon-local-after.pprof`) shows the tracker at
about a third of a smaller total. The rest of that total is the upload and job
handlers.

## What remains

- About 0.1 s of fixed pipeline per run, measured with an empty script (see above).
  Shortening it means changing the client/daemon protocol (fewer round trips, no
  workspace upload for an unchanged workspace) or the sandbox. That is not a
  one-day change, and it is not needed for the gate.
- About 0.1-0.15 s of daemon CPU per 3 s job on a 1-CPU submitter: PSS sampling
  (`smaps_rollup`, gopsutil's per-sample process creation time), plus the upload,
  exec and record handlers. On a submitter with more than one core, that work runs
  beside the job instead of in its place.
- The overhead was measured on a 1-CPU submitter, the worst case for daemon CPU,
  and on emulated containers sharing one host. A machine whose jobs get their own
  cgroup (`pipedpeer start` under systemd) never walked `/proc` at all, so the
  local-only gap measured here overstates what such machines paid before the fix.

## Consequences for the benchmarks

- The gate's comparison for short jobs (E23): on this lab a local-only run now
  costs about 0.14 s over plain Python (paired median; it was 0.51 s), and the first
  run after a daemon restart no longer pays an extra second.
- The split-diagnosis limitation "first run after a daemon restart about 1 s slower"
  is fixed. On this lab the cold forced median is 1.70 s against 2.63 s before.

## Tests

- `src/internal/daemonapi/coldstart_test.go` (`TestColdStartCaseTable`): R1 cold
  after restart with a known peer holding the closure, R2 a known peer that lost its
  store, R3 every known peer unreachable (discovery still runs), R4 fresh install,
  R5 warm repeat, R6 changed environment, R7 changed workspace (through the upload
  handler), R8 poller start. Discovery is faked with its 1 s window. Before the fix,
  5 of 8 failed (R1, R2, R6, R7 took 1.0 s and ran discovery; R8 had no peer after
  400 ms). R3-R5 are guard rows.
- `src/internal/daemonapi/peakmem_tree_test.go` (`TestTreeDescendantsCaseTable`):
  P1 two children and P2 grandchildren against a full `/proc` scan, P3 an exited
  root, P4 the scan fallback and P5 the children files, both on a fake `/proc`.
  Before the fix, 5 of 5 failed (the functions did not exist).
- `go test ./internal/daemonapi/` and `scripts/shim-check.sh` pass.

## Reproduce

```
CGO_ENABLED=0 go build -o <bin>/pipedpeer ./src
LAB_NAME=perf1 LAB_MEM=1g LAB_CPUS="1 8 2 1" PIPEDPEER=<bin>/pipedpeer LAB_WORK=<dir with task.py, meas.py> scripts/lab-emu.sh up 4
# in container 1: mkdir /root/sd; cp /work/task.py /root/sd; : > /root/sd/.pipedpeerignore
# one pipedpeer run builds the job environment; set PY and RUN in meas.py to its python and bin/run
docker exec ppperf1-1 <PY> -I /work/meas.py 10 set1 plain local force auto
# cold: in each container "pipedpeer stop; pipedpeer start", then at once:
docker exec ppperf1-1 <PY> -I /work/meas.py 1 cold force
LAB_NAME=perf1 scripts/lab-emu.sh down
```

Raw data is in `docs/benchmarks/raw/run-overhead/`: `set{1,2}-{before,after}.jsonl`
(one JSON line per run), `decomp-before.jsonl`, the daemon CPU profiles, and the
`meas.py`, `taskt.py` and `prof3.py` harness. The `local` arm in `meas.py` is the
local-only command, and records with `"tag"` ending `-cold` are the cold forced
runs.
