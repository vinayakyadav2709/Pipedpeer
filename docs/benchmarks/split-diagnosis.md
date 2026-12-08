# The 8:2:1 split case: diagnosis

**Verdict: NOT-A-BUG.** The recorded "measured split 1.3x slower than local" result
was a benchmark-harness artefact, not a division fault. On the same 1:8:2:1 lab the
current build runs the case in 1.47 s forced and 1.44 s under `--distribute auto`,
against 2.69 s for plain Python on the submitter (0.55x local). The cause sits
**elsewhere**: the local time was inferred for `Pool(1)` while the measured runs
used a widened origin pool, because `PIPEDPEER_RESPECT_POOL_SIZE=1` set in the
client's environment never reaches the script. The division sim's P6S policy (unit A2)
is not needed for this case.

All numbers are from an emulated lab (containers with CPU quotas on one 16-thread
host, `lan` netem profile), labelled emulated.

## The case

`scripts/bench-split.sh`: 48 items of a pure-Python loop (1.5M increments,
about 55 ms each on one core) through `multiprocessing.Pool(1)`, run as
`PIPEDPEER_RESPECT_POOL_SIZE=1 pipedpeer run task.py --distribute force`. The
recorded medians (commit 8f09971, 2026-08-27) were 3.61 s with a headcount split
and 2.87 s with the measured split. The commit message stated that the headcount split
was "1.6x slower than not distributing at all", which puts local at about 2.3 s. That
local time was inferred and never measured. At the time the submitter was the
(unquota'd) host and the workers were three containers with 8, 2 and 1 CPUs
(`scripts/lab-hetero.sh` at 8f09971). Since 2026-10-15 the bench header describes
a four-container lab with a 1-CPU submitter (`LAB_CPUS="1 8 2 1"`), which is the
lab used here.

## Method

- Lab: `LAB_NAME=splitdiag LAB_CPUS="1 8 2 1" scripts/lab-emu.sh up 4` (1.5 GB per
  container, `lan` profile), with the binary built from this tree. Container 1 submits.
  The historical build was rerun as well: 8f09971 was extracted with `git archive`, built,
  and run in an identical lab (`LAB_NAME=splitold LAB_API_PORT=38080`; that build
  also needs `experimental-features = nix-command flakes` in each container's
  `/etc/nix/nix.conf`).
- Arms, interleaved round by round, 10 rounds each. Wall time is taken inside the
  submitting container around the command.
  - `plain`: the job environment's own `python3 task.py`, with no pipedpeer.
  - `noshim`: `pipedpeer run -e PIPEDPEER_SHIM=0 task.py` (pipedpeer, nothing intercepted).
  - `auto`: `pipedpeer run -e PIPEDPEER_RESPECT_POOL_SIZE=1 -e PIPEDPEER_VERBOSE=1 task.py`.
  - `force`: as `auto` plus `--distribute force` (measured split).
  - `headcount`: as `force`, with the submitter's daemon restarted under
    `PIPEDPEER_POOL_SPLIT=headcount` (10 rounds interleaved with `plain`).
  - `bench`: `scripts/bench-split.sh:51` verbatim.
  - `cold`: every daemon restarted, then one `force` run (5 repetitions).
  - Build 8f09971: `plain`, `noshim`, `bench`, `force1` and `auto1` (the
    `force`/`auto` commands without `PIPEDPEER_VERBOSE`, which that build lacks).
  - Host: plain `python3 -I taskw.py 1` and `taskw.py 15` on the 16-thread host,
    the original submitter (10 each).
- No switch makes the submitter's daemon take a share of a chunk posted by its own
  shim: such a chunk is the remote half of a race whose local half the shim already runs
  (`poolrun.go:154`). The submitter therefore always participates, through the shim's
  local lane.
- Kept per run (`docs/benchmarks/raw/split-diag/<set>/<arm>-r<k>/`): `time`, host
  load, `run.log`, `receipt.json`, `steps.json`, `metadata.json` and the slice of
  every node's `daemon.log` written during the run. Summary:
  `python3 -I docs/benchmarks/raw/split-diag/analyse.py` (writes `runs.csv`; its
  output is `summary.txt`). Medians carry 95% percentile-bootstrap CIs (10,000 resamples).
- Host load: another workload shared the host during set `main` (load 10-21 in
  rounds 6-10). Set `main2` repeats it on a quiet host (load about 3) and is the
  reference. `main` is kept as the contention sample.

## Results

excluded (failed run): old8f09971 noshim r2 rc=1
| set | arm | n | median wall s | 95% CI | min | max | median host load |
|---|---|---|---|---|---|---|---|
| main2 | auto | 10 | 1.44 | 1.40-1.52 | 1.34 | 1.76 | 3.1 |
| main2 | bench | 10 | 1.42 | 1.34-1.49 | 1.28 | 1.67 | 3.2 |
| main2 | force | 10 | 1.47 | 1.38-1.53 | 1.35 | 1.57 | 3.2 |
| main2 | noshim | 10 | 3.21 | 3.16-3.34 | 3.14 | 3.50 | 3.2 |
| main2 | plain | 10 | 2.69 | 2.65-3.27 | 2.58 | 3.37 | 3.3 |
| main | auto | 10 | 1.73 | 1.42-3.30 | 1.23 | 4.68 | 11.4 |
| main | bench | 10 | 1.55 | 1.39-3.07 | 1.30 | 5.80 | 11.9 |
| main | force | 10 | 2.09 | 1.53-3.55 | 1.43 | 5.77 | 11.9 |
| main | noshim | 10 | 4.41 | 3.00-10.22 | 2.88 | 11.14 | 10.4 |
| main | plain | 10 | 4.22 | 2.96-5.74 | 2.64 | 6.85 | 10.1 |
| headcount | headcount | 10 | 1.56 | 1.40-1.69 | 1.38 | 1.85 | 8.1 |
| headcount | plain | 10 | 2.79 | 2.63-3.16 | 2.54 | 3.36 | 7.6 |
| old8f09971 | auto1 | 10 | 2.56 | 2.37-2.69 | 2.22 | 3.23 | 1.3 |
| old8f09971 | bench | 10 | 5.98 | 5.29-7.76 | 5.07 | 8.38 | 1.3 |
| old8f09971 | force1 | 10 | 2.30 | 2.27-2.39 | 2.10 | 2.71 | 1.2 |
| old8f09971 | noshim | 9 | 3.39 | 3.09-3.45 | 2.88 | 4.09 | 1.4 |
| old8f09971 | plain | 10 | 2.63 | 2.55-2.68 | 2.50 | 2.88 | 1.3 |
| cold | force | 5 | 2.54 | 2.52-3.03 | 2.52 | 3.03 | 2.2 |

Gate check (decision rule: auto correct iff auto <= min(local, force) x 1.05 + 0.1 s):
1.44 <= min(2.69, 1.47) x 1.05 + 0.1 = 1.64. **Auto distributes, and that is correct.** The shim's
decision in all 10 `auto` runs was "44 items x 0.049-0.071 s = 2.1-3.1 s of work, over
the 0.50 s worth a round trip".

One `noshim` run of the 8f09971 build failed (exit 1 before the script ran) and is excluded.

### Where the time goes

Medians in seconds. `total` and `script` come from `steps.json`. `head` runs from
script start to the first remote send: interpreter start, shim import, pool start and the
4-item local measuring head. `remote phase` runs from the first send to the last result
received. `tail` runs from there to script exit.

| set | arm | wall | total | script | env_send | head | remote phase | tail | remote items | plans | 1-CPU peer declined |
|---|---|---|---|---|---|---|---|---|---|---|---|
| main2 | auto | 1.44 | 1.39 | 1.33 | 0.035 | 0.59 | 0.66 | 0.11 | 36 | 0 | 0 |
| main2 | bench | 1.42 | 1.38 | 1.32 | 0.035 | 0.57 | 0.62 | 0.10 | 36 | 0 | 0 |
| main2 | force | 1.47 | 1.45 | 1.36 | 0.035 | 0.57 | 0.66 | 0.12 | 36 | 8 | 4 |
| main2 | noshim | 3.21 | 3.18 | 3.13 | 0.035 | nan | nan | nan | nan | 0 | 0 |
| main | auto | 1.73 | 1.70 | 1.60 | 0.037 | 0.63 | 0.83 | 0.13 | 35 | 0 | 0 |
| main | bench | 1.55 | 1.53 | 1.44 | 0.053 | 0.68 | 0.72 | 0.10 | 36 | 0 | 0 |
| main | force | 2.09 | 2.04 | 1.94 | 0.036 | 0.76 | 0.79 | 0.09 | 34 | 8 | 8 |
| main | noshim | 4.41 | 4.39 | 4.30 | 0.037 | nan | nan | nan | nan | 0 | 0 |
| headcount | headcount | 1.56 | 1.53 | 1.48 | 0.034 | 0.56 | 0.68 | 0.11 | 34 | 8 | 0 |
| cold | force | 2.54 | 2.51 | 1.42 | 1.060 | 0.54 | 0.83 | 0.05 | 34 | 8 | 1 |

For `force` on the quiet host (1.47 s): client and pre-script 0.11 s, head 0.57 s,
remote phase 0.66 s (44 items over three peers plus the local lane), tail 0.12 s. The
serial head is the largest single component. It belongs to the shim's measuring design,
not to the split.

### Per-peer timeline

Seconds from script start, medians over runs. ppsplitdiag-2/3/4 have 8/2/1 CPUs.
`first queue` is the first part's arrival at the peer, `first compute` its first
item, `last compute` its last item. Results are back at the submitter at
head + remote phase (1.23 s for `force`). Workers were warm in every warm run: the
peer queue wait was under 10 ms, so `first queue` and `first compute` coincide. A
worker spawn ("spawning warm worker") appears only in the cold runs.

| set | arm | peer | parts | compute s | first queue | first compute | last compute |  (seconds from script start, medians)
|---|---|---|---|---|---|---|---|
| main2 | auto | ppsplitdiag-2 (10/10 runs) | 7 | 0.73 | 0.60 | 0.60 | 1.20 |
| main2 | auto | ppsplitdiag-3 (10/10 runs) | 6 | 0.54 | 0.60 | 0.60 | 1.20 |
| main2 | auto | ppsplitdiag-4 (7/10 runs) | 2 | 0.12 | 0.94 | 0.94 | 1.20 |
| main2 | bench | ppsplitdiag-2 (10/10 runs) | 7 | 0.68 | 0.57 | 0.57 | 1.19 |
| main2 | bench | ppsplitdiag-3 (10/10 runs) | 5 | 0.52 | 0.57 | 0.57 | 1.15 |
| main2 | bench | ppsplitdiag-4 (8/10 runs) | 2 | 0.17 | 0.96 | 0.96 | 1.20 |
| main2 | force | ppsplitdiag-2 (10/10 runs) | 8 | 0.85 | 0.58 | 0.58 | 1.22 |
| main2 | force | ppsplitdiag-3 (10/10 runs) | 8 | 0.85 | 0.58 | 0.58 | 1.17 |
| main2 | force | ppsplitdiag-4 (10/10 runs) | 6 | 0.52 | 0.58 | 0.58 | 1.17 |
| main | auto | ppsplitdiag-2 (10/10 runs) | 6 | 0.96 | 0.64 | 0.64 | 1.37 |
| main | auto | ppsplitdiag-3 (10/10 runs) | 6 | 0.92 | 0.71 | 0.71 | 1.49 |
| main | auto | ppsplitdiag-4 (2/10 runs) | 3 | 1.12 | 0.74 | 0.74 | 2.47 |
| main | bench | ppsplitdiag-2 (10/10 runs) | 8 | 0.83 | 0.69 | 0.69 | 1.33 |
| main | bench | ppsplitdiag-3 (10/10 runs) | 6 | 0.90 | 0.69 | 0.69 | 1.33 |
| main | bench | ppsplitdiag-4 (2/10 runs) | 4 | 0.87 | 0.99 | 0.99 | 1.93 |
| main | force | ppsplitdiag-2 (10/10 runs) | 9 | 1.24 | 0.77 | 0.77 | 1.68 |
| main | force | ppsplitdiag-3 (10/10 runs) | 8 | 1.24 | 0.77 | 0.77 | 1.64 |
| main | force | ppsplitdiag-4 (5/10 runs) | 3 | 0.52 | 1.12 | 1.12 | 1.72 |
| headcount | headcount | ppsplitdiag-2 (10/10 runs) | 10 | 0.93 | 0.58 | 0.58 | 1.33 |
| headcount | headcount | ppsplitdiag-3 (10/10 runs) | 10 | 0.94 | 0.58 | 0.58 | 1.25 |
| headcount | headcount | ppsplitdiag-4 (10/10 runs) | 6 | 0.80 | 0.58 | 0.58 | 1.19 |
| cold | force | ppsplitdiag-2 (5/5 runs) | 10 | 0.92 | 0.62 | 0.62 | 1.36 |
| cold | force | ppsplitdiag-3 (5/5 runs) | 7 | 0.73 | 0.61 | 0.61 | 1.28 |
| cold | force | ppsplitdiag-4 (5/5 runs) | 5 | 0.57 | 0.62 | 0.62 | 1.28 |

Plan lines (`[pool] plan: ... (predicted X s, best single device Y s)`, daemon log of
the submitter) appear only in forced runs. In `auto` every shim chunk is under the
8-item split floor (`poolrun.go:122`) and goes whole to the soonest peer. Example
(`main2/force-r5`): a plan "12=2, 13=2, 14=1, predicted 0.12 s" was followed by
"5 items in 88 ms". The chunks were planned concurrently, so their predictions include
the backlog.

## Hypotheses

| | Hypothesis | Result | Evidence |
|---|---|---|---|
| H1 | Local is not 2.3 s | **Partly confirmed.** `Pool(1)` local is 2.35 s on the original host and 2.69 s on the 1-CPU submitter, so the 2.3 s inference was right for `Pool(1)`. The runs it was compared with did not run `Pool(1)`: their origin pool was widened to 15-16 workers (H6). On the host a 15-worker local run takes 0.43 s. | `host-plain/host-plain.csv`; table above |
| H2 | The run was forced, so the gate never ran | **Confirmed, and no fault.** Under auto the gate ships (2.1-3.1 s of tail work > 0.5 s) and auto takes 1.44 s, within the decision rule. Since 7db94e3 (2026-10-15, `run_cmd.go:567` `SetInterspersed(false)`), `bench-split.sh:51` passes `--distribute force` to the script, so the bench itself now runs auto (`bench` 1.42 s). | `main2/auto-*`, receipts `decisions[].why` |
| H3 | Per-peer fixed startup is missing from the plan | **Refuted as the cause.** Warm, the per-chunk plan error is about 0.1 s and the race absorbs it. A cold first run after a daemon restart costs +1.07 s, almost all of it `env_send` (1.06 s cold against 0.035 s warm), which happens before the script starts and outside the split. The script part is 1.42 s cold against 1.36 s warm. | `cold-*/`, `steps.json` env_send |
| H4 | Peers advertise 16 cores under a quota | **Confirmed fact, negligible effect.** Every container reports `cpu_cores` "16" (`nodes.json`), so cold plans give the 1-CPU peer full shares. Measured rates correct this: warm forced runs decline it in 4 of 8 plans. Headcount and measured splits differ by 0.09 s (1.56 against 1.47, CIs overlapping; headcount ran at higher host load). Small FAC2 chunks plus racing make the split ratio almost irrelevant here. | `nodes.json`, `headcount/`, daemon logs |
| H5 | Fixed per-run overhead (about 0.8 s) | **Confirmed on the local path, absent on the distributed one.** A pipedpeer run with nothing intercepted costs 0.52 s more than plain Python today (3.21 against 2.69) and 0.76 s more at 8f09971 (3.39 against 2.63). Distributed runs pay 0.09 s before the script. | `noshim` rows; component table |
| H6 | Serialisation, or CPU contention | **Serialisation refuted:** 5 B per pickled argument, 17 B per result, under 300 B per request, under 1 ms in total. **Contention confirmed as the mechanism of the recorded slowdown:** with the client-environment `PIPEDPEER_RESPECT_POOL_SIZE=1` not forwarded, the shim widens `Pool(1)` to every core it sees. In the lab the 8f09971 build runs 16 workers on the 1-CPU submitter (`run.log`: "using 16 workers, not the 1 requested (cores=16)"), and the verbatim bench takes 5.98 s, against 2.30 s with the variable passed by `-e`. Host contention from other workloads slows every arm (`main`: plain 4.22, force 2.09) but does not reverse the order. | `old8f09971/bench-*` against `force1-*`; `main` against `main2` |

## Cause

The 1.3x figure divides a distributed run by a local run that was never measured,
and the two did different work. The bench put `PIPEDPEER_RESPECT_POOL_SIZE=1` in the
client's environment. Neither the 8f09971 build nor today's build passes the client
environment to the script (verified: the script sees the variable only through
`-e`). So the shim sized the origin pool to the machine, not to 1. Sized to the
machine, the matching local run is a 15-worker pool (0.43 s on the host), not the
inferred 2.3 s. With the pool actually held at one worker, the 8f09971 build runs the
case at parity with local (2.30 s against 2.63 s, 0.87x) and today's build at 0.55x.
Nothing in the split was responsible: the measured split, the headcount split and the
cold (prior-only) split all land within 0.1 s of one another once the head and
`env_send` are accounted for.

One measured limitation remains. The first run after a daemon restart pays about 1 s of
environment announcement (`env_send`) and lands at local speed (2.54 s against 2.69 s).
It is not slower than local, but it is no faster.

Limits: one host, emulated links, and Python 3.14 in the lab against 3.15 on the host.
The original host-submitter run was not repeated, because that needs a daemon on the
user's host. The claim that its pool was widened rests on the same code path, verified
with the same build in a container.

## Consequences

- Paper: drop the 1.3x slowdown. Report the 1:8:2:1 case as measured here: local 2.69 s,
  forced 1.47 s, auto 1.44 s, headcount 1.56 s, and the first run after a daemon restart
  2.54 s.
- Unit A2 (P6S division) is parked: this case gives it nothing to fix.
- Harness: `scripts/bench-split.sh:51` should read
  `"$cli" run -e PIPEDPEER_RESPECT_POOL_SIZE=1 --distribute force task.py`. Today it runs
  auto, and the variable has never reached the script.

## Reproduce

```
CGO_ENABLED=0 go build -o <bin>/pipedpeer ./src
LAB_NAME=splitdiag LAB_CPUS="1 8 2 1" PIPEDPEER=<bin>/pipedpeer LAB_WORK=<dir with task.py> scripts/lab-emu.sh up 4
# in container 1: mkdir /root/sd; cp /work/task.py /root/sd; : > /root/sd/.pipedpeerignore
docs/benchmarks/raw/split-diag/driver.sh <outdir> 10 plain noshim auto force bench
python3 -I docs/benchmarks/raw/split-diag/analyse.py
LAB_NAME=splitdiag scripts/lab-emu.sh down
```
`driver.sh` takes `P` (container prefix) and `PY` (the job environment's
interpreter, printed by `exe.py` run under pipedpeer) from the environment.
