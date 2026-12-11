import itertools

import pytest

import oceanliner

_n = itertools.count()


@pytest.fixture
def name() -> str:
    """A channel name unique to the test (the registry is process-global)."""
    return f"t{next(_n)}"


@pytest.fixture(autouse=True)
def _clean() -> None:
    oceanliner.sweep_closed(0)
    oceanliner.async_sweep_closed(0)
