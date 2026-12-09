# Rehearsal 1b: the GCP campaign on the local container lab

All results here are **emulated**: Docker containers on one 16-thread, 13.5 GiB host with per-container CPU quotas (`docker update --cpus`) and netem link profiles. The host ran unrelated heavy work during the rehearsal (1-minute load 0.1 to 121), so **no timing below is a measurement**: it shows the harness runs end to end, not how fast anything is, and no threshold or estimate is tuned from it.

## What ran

The same entry point the GCP run uses, `scripts/campaign/gcp/run-paper.sh`, with `RUN_PAPER_BACKEND=local`.

| Phase | Machines (CPU quota) | Workload | Outcome |
|---|---|---|---|
| smoke | pc00 2, pc01 4, pc02 2; cable 20 Mbit/s, 30 ms | E5; E23 GT50_10 x 1 repeat, all arms incl. ablation, busy peer, first-run | complete, every row result_ok |
| uneven-small | pc00 2, pc01 4, pc02 2, pc03 1; lan, fibre 20 ms, cable 30 ms, unsteady | E5; E23 GT5_2, GT50_10, GT500_10, A821, W2S x 1 repeat, plus busy peer, first-run, unsteady, ablation | complete, 142 rows, none failed |
| even | pc00-pc03 2 each; lan, fibre, cable | E23 same points | complete, 73 rows, none failed |
| scale N=4 | pc00 2, 4 peers 1 each; lan | E24 NOOP, STRONG, WEAK, COLD x 1 repeat | complete, 15 rows, none failed; join time recorded for every cold-join arm |

GP20M_10 was left out of the reduced grid: its in-process 20 M-element arrays filled pc00's 4 GiB container (the GCP submitter has 16 GB).

## Checks

- Rows and receipts: every E23 run wrote its runs.jsonl record and e23.csv row; gate fields (choice, remote and local items, planned times) are filled for every pipedpeer arm; emulated = 1 on every row.
- Raw evidence per block: facts, kernel and user journals, Ray logs, 1 s vmstat, Ray memory samples and the run directories for every PC; per-profile ping matrices and iperf rows.
- Link shaping: each profile applied and cleared on every PC, including the unsteady cycler directly after a fixed-rate profile; no qdisc left after a block.
- Ray guard: the watchdog stayed `ok` throughout; peak Ray memory 1.85 GiB on the submitter, under 1 GiB on each peer.
- Resume: a run stopped mid-block and restarted skipped every finished step and run.
- Teardown: `run-paper.sh down` removed every container and the results volume after `fetch` copied the results out and packed them. A second `fetch` packs without the lab bundle, because collect.sh refuses a non-empty bundle directory.
- Analysis: analyse_scale.py reads the E24 data and, with one run per arm, excludes every point (it needs two) while still writing its tables and figures. analyse_gate.py and analyse_ablation.py read the rehearsal data and exclude every point, as designed, because each arm has one repeat (they need three). With the minimum lowered to one in a scratch copy, analyse_gate.py writes all its outputs (points, summary, LaTeX tables, gate map, regret CDF).

## Harness defects found and fixed

1. The GCP smoke passed its one point to e23.sh through the environment, which e23.sh overwrites: the smoke would have run the whole E23 grid. It now passes flags.
2. Ray 2.61 enables token authentication by default; workers could not join the head. cluster.sh now copies the head's token to every worker over ssh stdin.
3. calibrate.sh and the Dask worker count read the CPU count from a hosts.tsv column that GCP does not write and that holds the host's thread count in the container lab. Both now use the cgroup-aware usable-CPU probe; E24's WEAK sizing likewise.
4. run-paper.sh never staged the workload files before calibration, and captured machine facts before the software was installed.
5. shape.sh replaced the root qdisc in place, which on a real kernel keeps the old netem child: switching profiles failed or kept the old delay. It now clears the link first. The test double of tc was corrected to behave like the kernel.
6. network.sh measured only the first peer (ssh read the loop's input).
7. E23's 10 h budget applied to each set block separately, so the default campaign planned about 44 h. The cap now covers every block of the run (see below).
8. Local backend only: CPU quotas, set labels, a lab smaller than the set, environment passthrough, result fetch, the worktree's git directory, and `up` creating the wrong number of machines.

## E23 budget for the GCP run

With the default layouts (zone, regions) and sets (uneven, even), the uncut plan is 3,615 runs, 43.6 h by the calibrated estimate. The cap now applies to the whole run and cuts in a fixed order: repeats 5 to 3 on points whose arms differ by more than 30% in the rehearsal, then even x fibre, even x lan, the floor ablation, then the first-run, busy and unsteady extras (first-run kept on lan, unsteady never cut). It never cuts the uneven set or the 72 gate points the accuracy bound needs.

| Block | Points | Repeats | Hours |
|---|---|---|---|
| zone / uneven / lan | 18 | 5 (A821, GT50_10: 10) | 7.5 |
| zone / uneven / unsteady | 6 | 3 | 0.5 |
| regions / uneven / fibre | 18 | 5 (10) | 7.7 |
| regions / uneven / cable | 18 | 5 (10) | 7.0 |
| regions / even / cable | 18 | 5 (10) | 7.0 |

Total 29.6 h with 72 gate points: the 10 h cap cannot be met without cutting a protected point. The repeat cut needs this rehearsal's arm medians, which a one-repeat rehearsal does not provide; even with it applied to every point the total is 19.3 h. Meeting 10 h needs fewer workloads per block, no warm-up runs, or a longer run.

## E24 at N=8

Not run here. Nine machines under the lab's memory cap (host RAM less 5 GiB) leave 640 MiB per peer; the per-peer environment build during install needs about 1.3 to 1.5 GiB, and eight peers at their limit drove the host into memory thrashing. N=8 runs on GCP only; the local run used N=4.
