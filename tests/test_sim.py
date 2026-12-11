"""Deterministic simulation + property tests (see tests/sim/sim.py)."""

import json
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from tests.sim import sim
from tests.sim.sim import BUGS, SimFailure, check_seed, gen_plan, run_plan


def pytest_generate_tests(metafunc):
    if "seed" in metafunc.fixturenames:
        lo = metafunc.config.getoption("--sim-start")
        n = metafunc.config.getoption("--sim-seeds")
        metafunc.parametrize("seed", range(lo, lo + n))


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_dst_seed(kind, seed):
    """One generated plan per seed, model vs real in lockstep. On failure: shrunk plan saved to tests/sim/bugs/."""
    check_seed(kind, seed)


@pytest.mark.parametrize("path", sorted(BUGS.glob("*.json")), ids=lambda p: p.stem)
def test_bug_base_replay(path):
    """Every plan ever saved to the bug base must keep passing (regression corpus)."""
    run_plan(path.name.split("-")[0], json.loads(path.read_text()))


@pytest.mark.parametrize("kind", ["sync", "async"])
@pytest.mark.parametrize("s", [0, 1, 2, 3, 4])
def test_same_seed_same_run(kind, s):
    """Determinism: a seed always yields the same plan and the same observable results."""
    assert gen_plan(kind, s) == gen_plan(kind, s)
    assert run_plan(kind, gen_plan(kind, s)) == run_plan(kind, gen_plan(kind, s))


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_different_seeds_differ(kind):
    assert len({json.dumps(gen_plan(kind, s)) for s in range(20)}) == 20


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_shrinker_minimises_a_failing_plan(kind, monkeypatch):
    """Sanity-check the harness itself: break the model on purpose, the sim must notice and shrink."""
    from tests.sim import model

    target = model.SPub if kind == "sync" else model.APub
    orig = target.publish
    monkeypatch.setattr(target, "publish", lambda self, d: orig(self, d) + 1)  # off-by-one oracle
    plan = gen_plan(kind, 7)
    assert sim.fails(kind, plan)
    small = sim.shrink(kind, plan)
    assert sim.fails(kind, small) and len(small) < 10


# ── hypothesis: same executor, shrinking done by hypothesis ──────────────────

OPS = {
    "sync": ["pub", "sub", "publish", "wait", "recv", "rto", "try", "next", "drain", "detach", "drop",
             "detachp", "dropp", "close", "reopen", "sweep", "adv", "bad"],
    "async": ["pub", "sub", "publish", "pubsync", "recv", "next", "drain", "resub", "detach", "drop",
              "detachp", "dropp", "close", "reopen", "sweep", "adv", "bad"],
}


@pytest.mark.parametrize("kind", ["sync", "async"])
def test_hypothesis_plans(kind, request):
    n = request.config.getoption("--hypothesis-examples")
    op = st.tuples(st.sampled_from(OPS[kind]), st.integers(0, 999), st.integers(0, 999), st.integers(0, 999))

    @settings(max_examples=n, deadline=None, suppress_health_check=list(HealthCheck), database=None)
    @given(st.lists(op.map(list), min_size=1, max_size=80))
    def prop(plan):
        run_plan(kind, plan)

    prop()
