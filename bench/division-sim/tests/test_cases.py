"""Case table for the division simulator (written before the simulator).

| Input | Expected |
|---|---|
| 1 machine (submitter only), any policy | makespan = local time (+0) |
| 2 equal machines, zero setup, known speeds, divisible work | P2 ~ oracle; P1 ~ oracle |
| zero setup, speeds 8:1 | P1 slower than P2/P4/P6 |
| peer whose setup > local job time | P6 does not admit it; makespan = P0 within d |
| all environments warm | P6 ~ P4 |
| rate estimates 50% wrong | P4/P6 absorb it better than P2 |
| peer dies mid-run | every policy with the submitter racing completes |
| 8:2:1 lab, ~2.3 s local, measured setup | P1 ~1.6x, P2 ~1.3x slower than P0 |
"""
import math

import numpy as np
import pytest

from divsim import model
from divsim.sim import POLICIES, oracle, run


def d_tol(sc):
    """The small d a policy may lose to local: 5% of local time + 0.1 s."""
    return 0.05 * sc.t_local + 0.1


@pytest.mark.parametrize("policy", POLICIES)
def test_single_machine_is_local_time(policy):
    sc = model.make([1.0], n_items=50, t_local=7.0, cv=0.5, seed=3)
    assert run(policy, sc).makespan == pytest.approx(sc.t_local, abs=1e-9)


def test_two_equal_zero_setup_near_oracle():
    sc = model.make([1.0, 1.0], n_items=100, t_local=10.0)
    lb = oracle(sc)
    assert lb == pytest.approx(5.0, rel=0.01)
    assert run("P2", sc).makespan == pytest.approx(lb, rel=0.05)
    assert run("P1", sc).makespan == pytest.approx(lb, rel=0.05)


def test_speeds_8_to_1_headcount_loses():
    sc = model.make([1.0, 8.0], n_items=180, t_local=18.0)
    p1 = run("P1", sc).makespan
    for p in ("P2", "P4", "P6"):
        assert p1 > 1.5 * run(p, sc).makespan, p


def test_peer_setup_beyond_local_time_not_admitted():
    # 2 GB missing over 10 Mbit/s = 1600 s of shipping against a 10 s job
    sc = model.make([1.0, 4.0], n_items=100, t_local=10.0, missing=[0, 2e9],
                    bw_mbit=[0, 10], interp=[0, 1.0], h=[0, 0.05])
    r6 = run("P6", sc)
    assert 1 not in r6.used and 1 not in r6.shipped
    assert abs(r6.makespan - run("P0", sc).makespan) <= d_tol(sc)


def test_all_warm_env_term_adds_nothing():
    ratios = []
    for seed in range(10):
        rng = np.random.default_rng(seed)
        sp = np.r_[1.0, rng.uniform(0.25, 2.0, 4)]
        sc = model.make(sp, n_items=200, t_local=30.0, cv=0.3,
                        interp=np.r_[0, rng.uniform(0.3, 2.0, 4)],
                        h=np.r_[0, np.full(4, 0.05)], seed=seed)
        ratios.append(run("P6", sc).makespan / run("P4", sc).makespan)
    assert abs(np.median(ratios) - 1) <= 0.05, ratios


def test_rate_errors_absorbed_by_self_scheduling():
    p2, p4, p6 = [], [], []
    for seed in range(10):
        rng = np.random.default_rng(100 + seed)
        sp = np.r_[1.0, 4.0, 2.0, 0.5]
        err = np.r_[0, rng.choice([-0.5, 0.5], 3)]
        sc = model.make(sp, n_items=400, t_local=40.0, cv=0.2, est_err=err,
                        h=np.r_[0, np.full(3, 0.05)], seed=seed)
        p2.append(run("P2", sc).makespan)
        p4.append(run("P4", sc).makespan)
        p6.append(run("P6", sc).makespan)
    assert np.mean(p4) < np.mean(p2)
    assert np.mean(p6) < np.mean(p2)


@pytest.mark.parametrize("policy", ["P2", "P4", "P5", "P6"])
def test_peer_death_racing_policies_complete(policy):
    sc = model.make([1.0, 2.0, 2.0], n_items=120, t_local=12.0,
                    h=[0, 0.05, 0.05], death=(1, 1.0))
    r = run(policy, sc)
    assert math.isfinite(r.makespan)
    assert r.makespan < 1.2 * sc.t_local


def test_lab_8_2_1_validation():
    from divsim.labs import lab821
    sc = lab821()
    p0 = run("P0", sc).makespan
    assert p0 == pytest.approx(2.3, rel=0.15)
    assert run("P1", sc).makespan / p0 == pytest.approx(1.6, rel=0.15)
    assert run("P2", sc).makespan / p0 == pytest.approx(1.3, rel=0.15)
