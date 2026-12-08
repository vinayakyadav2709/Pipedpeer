"""Render results/summary.md from the analysis of a sweep (called by analyze.py)."""
from __future__ import annotations


def render(r: dict, regret: list) -> str:
    f3 = lambda x: f"{x:.3f}"
    pc = lambda x: f"{x * 100:.0f}%"
    s = r["sens_P6S"]
    verdict = "GO for 1a" if r["go"] else "NO-GO for 1a (paper 1b)"
    reg_rows = "\n".join(
        f"| {p} | {m:.3f} | {q:.2f} | {mx:.2f} | {n} |" for p, m, q, mx, n in regret)
    return f"""# Division simulation gate: paper 1a (method) vs 1b (system)

**Verdict: {verdict}.** In the setup-heavy regime ({r['n_regime']} configurations), the proposed environment-aware division (P6) is compared with the best of RUMR (P3), pull self-scheduling with tail cloning (P4), and placement-only environment awareness (P5). Against that baseline, P6 scores:

- **median paired ratio:** {f3(r['median'])} (GO needs <= 0.90);
- **bootstrap 95% CI:** [{f3(r['ci'][0])}, {f3(r['ci'][1])}], width {r['ci'][1] - r['ci'][0]:.3f} (GO needs the CI below 1.0);
- **wins:** {pc(r['win'])} of configurations (GO needs >= 60%).

The setup-aware term buys safety, not speed. Across all {r['n_rows']} runs, P6's worst case is {r['worst_ratio']:.2f}x local time. It exceeds local + d in {r['n_over_d']} runs, where d = 5% of local time + 0.1 s. P4 and P5 do far worse on that measure (table below).

Code: `divsim/`. Case table: `tests/test_cases.py`. Data: `results/sweep.csv` (one row per configuration and seed) and `results/per_config.csv`.

## Policies
- **P0:** local only.
- **P1:** headcount, equal static shares, no copies.
- **P2, current PipedPeer:**
  - shares from Eq. 2-3 and Algorithm 1, with the hand-set setup max(0.05 s, part overhead);
  - one static part per admitted machine;
  - backup copies when gain > max(setup, 0.2 s), as in `schedule.BackupWorth`.
- **P3, RUMR:**
  - UMR rounds (1:2:4) carry 1 - clip(error, 0.1, 0.5) of the work, sized by Eq. 3 with a latency-only setup;
  - a FAC2 pull tail takes the rest;
  - the submitter is added as a worker (a stronger baseline than published RUMR); no copies.
- **P4, pull self-scheduling:**
  - FAC2 chunks of ceil(R/2P);
  - Dolly-style tail cloning: an idle machine copies the outstanding part with the largest expected saving;
  - the submitter participates; every peer's environment ships at once over the shared uplink.
- **P5:** P4, but environments ship one at a time, fewest missing bytes first (ImageLocality-style, placement only).
- **P6, proposed:**
  - per-machine setup = missing bytes / measured bandwidth (with uplink contention among admitted peers) + interpreter start + part overhead;
  - that setup decides admission (Algorithm 1) and sizes a first wave of 50% of each Eq. 3 share;
  - the rest is pulled by weighted factoring, the submitter races, and the tail is cloned;
  - only admitted peers are shipped their environment.
- **P6S:** sensitivity variant outside the pre-registered rule. It is P6 shipping in P5's order.
- **Oracle:** fluid Eq. 3 with true speeds, setups and uplink sharing, taking the better of fair and smallest-first shipping. It is approximate: some runs beat it by up to 0.4%.

## Model validation (partial)
**8:2:1 quota lab.** The setup is `scripts/bench-split.sh` @8c9284c: 48 items, a forced submitter that does no work, and peers capped at 8, 2 and 1 CPUs. Peer start-up is modelled as 2.39 s + 0.40 CPU-s / quota. Both constants were fitted to the two measured medians, so this is a calibration, not an independent check.

| Run | Model | Measured |
|---|---|---|
| Local | 2.3 s (set) | 2.3 s |
| Headcount | 3.61 s (1.57x) | 3.61 s (1.6x) |
| Rate split | 2.76 s (1.20x) | 2.87 s (1.25x; reported as about 1.3x) |

The model also declines the 1-CPU peer, as the system did. It splits the remaining work about 9:1; the system split it about 3:1 (mismatch).

**Straggler convergence is not reproduced.** The lab ran one peer at a tenth of a CPU among equal 2-CPU peers, on 64 items of 75 ms; the rate estimate folds halfway per run. Slowdown against an equal cluster:

| Run | 1 | 2 | 3 | 4 |
|---|---|---|---|---|
| Model | 0.99x | 1.86x | 1.57x | 1.55x |
| Measured | 1.60x | 1.25x | 1.09x | 1.08x |

Three causes:
- The simulated P2 sends one part per machine. The code paces parts (PartSec, Depth) and copies an overdue part to the fastest free peer within run 1.
- Measured wall times include about 0.8 s of fixed per-run overhead.
- The lab's size is not recorded.

**Effect on the verdict.** P2 is not a decision baseline. P3-P6 share one machine, network and setup model and the same random draws, so their comparison is paired. Do not quote the model's absolute times for today's system.

## Parameter space
Latin hypercube, 600 configurations x 20 seeds, common random numbers.

| Parameter | Range | Source |
|---|---|---|
| Peers | 2-8 | brief |
| Speed spread | 1-8x | 8:2:1 lab; the scaling sweep went to 10x |
| Environment state | warm 20%, partial 40%, cold 40% | brief |
| Partial state, per peer | warm, cold, or 1-30% of the closure missing | 28.6 MB for one added package = 14% |
| Closure size | 200 MB-2 GB | measured 206 MB and 466 MB; cold 23.4 s vs warm 0.83 s |
| Home links | 10-100 Mbit/s per peer, 20-100 Mbit/s uplink | brief |
| LAN links | 1 Gbit/s | brief |
| Interpreter + pool start | 0.3-2 s | brief; the lab fit gave 2.4-2.8 s |
| Part overhead | 0.02-0.1 s | code prior 0.05 s; pool benchmark +0.07 s |
| Local job time | 1-300 s | brief |
| Items | 16-2000 | brief |
| Item cost CV | 0-1 | brief |
| Payload | 1 KB-4 MB per item | the scaling sweep went to 64 MB |
| Estimate error (rate, bandwidth, start-up) | up to +/-50% | brief |
| Straggler | 2-10x, unknown to the estimates, in 30% of configurations | measured tenth-CPU peer = 10x |

Each machine is a fluid pool: a part takes overhead + payload / bandwidth + cost / speed.

## Decision rule (fixed before the run)
- **Regime:** mean peer setup / local time in [0.1, 3], and environments cold or partially warm.
- **ratio_c:** P6's mean makespan over seeds, divided by the lowest such mean among P3, P4 and P5.
- **GO** requires all three:
  - median ratio_c <= 0.90;
  - the 10,000-resample bootstrap 95% CI below 1.0;
  - P6 winning >= 60% of regime configurations.

## Results
**P6, pre-registered:**
- median {f3(r['median'])}, CI [{f3(r['ci'][0])}, {f3(r['ci'][1])}], wins {pc(r['win'])};
- per-seed paired median {f3(r['seed_median'])};
- best baseline per configuration: P5 in {r['base_counts']['P5']}, P4 in {r['base_counts']['P4']}, P3 in {r['base_counts']['P3']}.

**P6S, sensitivity (same shipping order as P5):**
- median {f3(s['median'])}, CI [{f3(s['ci'][0])}, {f3(s['ci'][1])}], wins {pc(s['win'])}.
- With the shipping difference removed, the environment term moves the median by less than the 10% that would change the decision.

**Regret against local, all runs:**

| Policy | Median / P0 | p99 | Max | Runs > local + d |
|---|---|---|---|---|
{reg_rows}

- **P1 and P3** lose up to about 3000x, because static parts wait on cold peers.
- **P4 and P5** fail worst on short jobs with large per-item payloads on home links: pull hands chunks to peers whose transfer alone exceeds the local time.
- **P6** fails worst (1.5x) on 1-2 s jobs on home links with about 30% estimate error.

## Where P6 wins or loses
Regret below is the median over configurations of mean makespan / oracle.

| Env | Link | Setup ratio | n | Best policy (regret) | Best of P3-P5 | P6 regret | Median P6/best | P6 wins |
|---|---|---|---|---|---|---|---|---|
{chr(10).join(r['table'])}

- **Warm environments:** P6 wins by 2-4%, because its first wave saves part round trips (speed sizing, not the environment term).
- **Partially warm and cold, setup ratio 0.1-3:** P5 wins, because smallest-first shipping lets late starters simply pull later.
- **Cold, setup ratio above about 3:** P0 is best, and P4, P5 and P6 all fall back to local.
- **Cold LAN, low setup ratio:** P6 loses most (1.1-1.4x), from fair-share shipping; P6S removes this.

## Figures
- `fig1_paired_ratio.png`: P6 / best baseline in the regime.
- `fig2_win_map.png`: the same ratio over setup ratio x speed spread, by environment class; the shaded band is the regime.
- `fig3_regret_by_policy.png`: makespan / oracle per policy in the regime.

## Reproduce
```
cd bench/division-sim
uv run pytest -q
uv run python -m divsim.sweep results/sweep.csv 600 20
uv run python -m divsim.analyze results/sweep.csv results
```

## Limits
- Simulation only.
- Fluid machine model: no per-core granularity, and no payload contention on the uplink.
- P3 and P4 follow the published shapes; they are not ports of APST-DV or Ray.
- Validation is partial (see above).
"""
