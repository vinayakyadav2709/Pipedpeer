# GCP measurements for the paper

These scripts run the paper's measurements (E23 gate sweep, E5 environment
shipping, network baselines) on Google Compute Engine and remove everything
afterwards. Everything is driven by one command, `run-paper.sh`, started from
a checkout in Cloud Shell. The long phases run on a small driver VM under
`systemd --user`, so the browser can be closed while they run.

## Machines and links

All names, sizes and places are in `config.sh`.

- Driver `pp-driver` (e2-standard-2, us-central1): holds the checkout, builds
  pipedpeer, serves `lab-pc.sh` to the lab VMs, runs the campaign harness.
- Submitter `pp-pc00` (t2d-standard-4, 16 GB; Ray head), kept for the whole run.
- Uneven set: peers of 8, 4, 2 and 1 vCPUs (`pp-pc01`..`pp-pc04`).
  Even set: three 4-vCPU peers (`pp-pc05`..`pp-pc07`). Sets run one at a time.
- Scale set (E24): `pp-pc00` plus N peers of 2 vCPUs / 8 GB (`pp-pc10`..`pp-pc41`),
  N in `GCP_SCALE_NS` (4, 8, 16, 32), one zone, profile lan (cable added at N=16).
  N grows in place: each step creates only the extra peers, in one batched
  gcloud call per zone and type; all peers are deleted at the end.
- Layout `zone`: everything in one us-central1 zone, profile lan (unshaped).
  Layout `regions`: peers spread over us-central1, us-east1 and us-west1 (real
  inter-region delay), profiles fibre (100 Mbit/s egress) and cable (20 Mbit/s),
  shaped with `shape.sh` (tc tbf). Fallback `zone-delay` adds netem delay
  (20 ms fibre, 30 ms cable) in one zone when the other regions have no quota.
  Shaped links are emulated in every layout and labelled so.
- Ubuntu 24.04, 30 GB pd-balanced, on demand, no external addresses (Cloud
  NAT per region for downloads), ssh only through IAP. Every measured VM has
  `--max-run-duration=<hours>h --instance-termination-action=DELETE`: its
  planned hours plus 50 % (pc00, which lives for the whole run, 64 h; a set's
  peers their set block's, 17-26 h; the scale peers 11 h); the driver 168 h
  (7 days), from `up` through smoke, the wait for its check, run and fetch;
  `status` prints the driver's and pc00's time left and a WARNING line when
  either is close. `run-paper.sh estimate` prints them.

## Subcommands

Every command returns within about a minute. `up`, `fetch` and `down` start a
background job in Cloud Shell (own session, log appended to `~/pp-gcp/<job>.log`,
one at a time per name); `wait <job>` follows it for up to 80 s and ends with
`JOB <job> DONE`, `FAILED` or `RUNNING`. The smoke and the run are systemd
units on the driver. Settings made with `set` live in `~/.pipedpeer-gcp.env`
and are read by every call; `~/pp-gcp/notes.txt` keeps a short diary.

| Command | What it does | Wall time (estimate) |
|---|---|---|
| `run-paper.sh quota` | read-only; `OK`/`LOW` per quota metric with the need and the fallback; exit 2 if any LOW | 1 min |
| `run-paper.sh up` | job: APIs, VPC/subnets/firewall/NAT (each checked on its own), driver service account, driver VM, then on the driver a systemd unit that repairs dpkg, clones (a cut-off clone is replaced) and checks out `GCP_PIN_COMMIT`, installs the driver tools and starts `serve.sh`; ends with `UP-OK`; rerun resumes | 15-25 min |
| `run-paper.sh wait up|fetch|down [s]` | follows a job for up to s seconds (80) | at most s |
| `run-paper.sh smoke` | starts the smoke on the driver: pc00 + 2 peers in two regions, cable, GT50_10 x all arms x 1 repeat, E5 once, then deletes the 3 VMs; its results, calibration and state live in `results/lab-smoke`, never in the run's `results/lab` | ~1.5 h |
| `run-paper.sh clear-smoke` | stops the smoke if its unit still runs and deletes every measured VM; refused once the run has started (`REFUSED`); ends with `CLEAR-SMOKE-OK` | 1-3 min |
| `run-paper.sh estimate` | offline: the plan per set block and in total (E5, E23 with its ablation and extras, E24, setup), vCPU-hours, USD and INR, every backstop | seconds |
| `run-paper.sh run` | prints the plan, then starts the full run on the driver: per layout and set, create VMs, wait for `LAB-PC` lines, install, venv, calibrate (then the driver's own estimate), network baseline per profile, E5 once per layout, the interception and run-overhead measurements once on pc00, E23, raw evidence, delete the set; then E24 at each scale N; resumable. Refused (exit 3) while the smoke's unit still runs (`SMOKE-STILL-RUNNING`) or, before the run's first start, while a measured VM is up that the run did not create (`LEFTOVER-VMS`, e.g. a smoke that died before its end); both print the `clear-smoke` command. A VM whose zone or labels (`pp_phase`, `pp_layout`, `pp_set`, `pp_region`, `pp_life`) are not what the set needs is deleted and created again (`VM-REPLACED`), never reused | about 42 h (see the plan below) |
| `run-paper.sh status` | one screen: mode (run, else smoke), phase, the plan and its source, runs done/total, ETA in hours, last error, Ray state and stalls, BLOCKERS, cost estimate, the driver's and pc00's time left, WARNING lines (driver under 24 h, pc00 under 6 h, elapsed over 1.3 x the plan), `MEASURED-VMS` (the measured VMs still up, or `none`), the Cloud Shell jobs. The cost estimate counts every measured VM's life (smoke and run) with its disk/NAT extras and the driver since GCP started it | seconds |
| `run-paper.sh fetch` | job: `collect.sh` into a fresh folder and one tarball of every result tree on the driver while the run goes on, copied to `~/pp-results`, size and sha256 checked against the driver's; older tarballs and bundles removed on both sides; prints the `cloudshell download` line with the full path | 5-10 min |
| `run-paper.sh down` | job: deletes every VM of ours, the driver, routers/NATs, firewall rules, subnets, VPC and the driver service account | 5-10 min |
| `run-paper.sh nothing-left` | lists every resource; exit 0 and `NOTHING-LEFT` only when none of ours remain; a `FOREIGN-COUNT` line and `NOTE` lines for free leftovers (the project ssh key, enabled APIs) | 1 min |
| `run-paper.sh set NAME=VALUE` / `settings` | records / prints a setting (`GCP_SETS`, `GCP_LAYOUTS`, `GCP_SCALE_NS`, `GCP_BUNDLE`, `GCP_PROJECT`, zones incl. `GCP_DRIVER_ZONE`, `GCP_COST_STOP_INR`) | seconds |

Wall times are estimates; the local rehearsal (docs/benchmarks/rehearsal-1b.md)
checked that every step runs, not how long it takes.

## The plan

E23 runs under one cap over the whole run, `GCP_E23_BUDGET_H` (32 h). With the
default layouts and sets that keeps the uneven set on every profile with the
floor ablation and the extras (first-run arm, busy peer, unsteady profile) and
the even set on cable; even x lan and even x fibre are cut, so the zone/even
block has no E23 point and is skipped. `run-paper.sh estimate` with
config.sh's numbers (e23.sh/e24.sh --estimate on the rehearsal's calibration
fixture, 15 s per run):

| Part | Hours |
|---|---|
| E23 (incl. ablation 0.8 h and extras 1.7 h) | 31.3 |
| E24 (N = 4, 8, 16, 32) | 4.0 |
| E5 (once per layout) | 1.0 |
| Setup (7 set blocks: VMs, install, venv, network baseline, raw pull) | 5.3 |
| Once (pins, calibrate, interception start-up, run overhead) | 0.8 |
| **Total** | **42.3** |

After calibrate the driver runs e23.sh and e24.sh --estimate with pc00's
measured sizes and replaces the E23 and E24 parts; `status` shows which plan
it uses and an ETA (plan minus elapsed). pc00's backstop is fixed when it is
created; a driver plan that outgrows it is a NOTE in BLOCKERS.md.

## Quota and cost

Peak need (sets run one at a time; the scale block sets the peak):
T2D CPUs us-central1 68 (request 80), us-east1 4, us-west1 4; CPUs (all
regions) 72 (request 96); CPUs us-central1 2 (driver); SSD us-central1 1,020 GB
(request 1,100); VM instances us-central1 35 (request 40). `quota` names a
fallback for each LOW line, e.g. `GCP_SCALE_NS='4 8 16'` (scale up to 16 peers).

Estimated cost: about 880 vCPU-hours of t2d at USD 0.042 per vCPU-hour plus
the driver: about USD 40 (3,400 INR), a few USD more for disks, Cloud NAT and
inter-region traffic. The run stops itself above an estimated 18,000 INR
(`GCP_COST_STOP_INR`).

## Guard rails

- Every step is recorded when it finishes (`results/lab/gcp-run/done/`), so
  `run` after a crash or a driver reboot resumes at the first unfinished step.
  Inside E23 and E5 the harness skips runs already in `runs.jsonl`.
- The same error three times in a row, or a cost estimate above
  `GCP_COST_STOP_INR` (18,000 INR), stops the run: `results/lab/BLOCKERS.md`
  gets a `STOP` line, the raw evidence of the current set is pulled, and the
  measured VMs are deleted. The driver stays so `fetch` still works.
- Ray watchdog (`raywatch.sh`): before each Ray point and every 30 s during it,
  `ray status` must answer within 60 s. A stall logs `RAY-STALL` with the
  head's memory numbers to BLOCKERS.md, restarts Ray via `cluster.sh` and
  retries the point once; a second stall skips the Ray arm for that point.
  E23 opts in by wrapping its Ray runs with `$E23_RAY_GUARD guard <point> --`.
- Create is idempotent: an existing VM of the same name is reused when its
  zone and labels are what create would give it (its backstop: the one this
  result tree created it with), else deleted and created again; delete only
  ever touches names listed in `config.sh`.
- A Cloud Shell job counts as running only while its saved pid is alive and
  that process's command line is still `run-paper.sh _job <name>`.

## What a run keeps

Raw files are kept; CSVs are derived from them, never the only copy. The
`fetch` tarball holds `results/lab/`, including:

- per run: the run directory fetched from the submitter (stdout/stderr,
  exit code, `receipt.json`) and its `runs.jsonl` line with UTC start/end;
- per set (`raw/<mode>.<layout>.<set>/<pc>/`): machine facts (lscpu, nproc,
  memory, kernel, cgroup version, OS release, GCE machine type, zone, image),
  tool versions (pipedpeer, Python, Ray, Dask, numpy/pandas/sklearn, Nix), the
  driver's commit, 1 s samples (vmstat with steal time, Ray head memory), user
  and kernel journals for the set's window (daemon, Ray, Dask, run units, OOM
  lines), Ray session logs, and the PC's run directories, all compressed;
- per profile: the `SHAPE` line of every PC, `network-<layout>-<set>-<profile>.csv`
  (iperf3 and ping from the submitter) and a raw all-pairs ping matrix
  (`raw/net-<layout>-<set>-<profile>/`);
- the step timeline in UTC (`raw/timeline-utc.tsv`), the driver's journal,
  `gcp-vm-events.tsv` (VM lifetimes), `gcp-vm-backstops.tsv`, the plan
  (`plan.txt`, `plan-driver.txt`) and `cost-estimate.txt`;
- `raw/overhead/`: the interception start-up benchmark's JSON, Markdown, TeX
  and log (bench/interception-startup/run.py, 40 runs per condition on pc00)
  and the run-overhead records (`run-overhead.jsonl`, one JSON line per run:
  plain, local-only, warm forced, auto, cold forced), from scripts/campaign/overhead.sh.

## Files

`config.sh` (all names and sizes), `common.sh` (helpers), `quota.sh`,
`net.sh up|down`, `vms.sh create|wait|delete|status`, `startup.sh` (VM
startup script: fetches and checks `lab-pc.sh`, prints `LAB-PC` or
`LAB-SETUP-ERROR` on the serial console), `hosts.sh` (hosts.tsv, sets.tsv,
profiles.tsv), `shape.sh apply|clear|show`, `raywatch.sh check|guard`,
`rawcapture.sh facts|sampler-start|pull`, `driver-setup.sh`,
`nothing-left.sh`, `run-paper.sh`. Tests: `scripts/campaign/test/gcp_test.sh`
(fake gcloud and tc; no cloud access).

`RUN_PAPER_BACKEND=local` runs the same steps against the
`test-ubuntu-lab.sh` containers and never calls gcloud.
