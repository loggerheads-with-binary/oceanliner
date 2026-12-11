import itertools
import os

os.environ.setdefault("OCEANLINER_LOG", "off")  # before the extension loads; log tests use subprocesses

import pytest  # noqa: E402

import oceanliner  # noqa: E402

_n = itertools.count()


def pytest_addoption(parser):
    parser.addoption("--sim-seeds", type=int, default=150, help="DST seeds per kind (sync, async)")
    parser.addoption("--sim-start", type=int, default=0, help="first DST seed")
    parser.addoption("--hypothesis-examples", type=int, default=200)


@pytest.fixture
def name(request) -> str:
    """A channel name unique to the test (the registry is process-global)."""
    return f"t{next(_n)}_{request.node.name[:20]}".replace("[", "_").replace("]", "").replace(" ", "_")


@pytest.fixture(autouse=True)
def _clean() -> None:
    oceanliner.sweep_closed(0)
    oceanliner.async_sweep_closed(0)
    oceanliner.object_sweep_closed(0)
    oceanliner.async_object_sweep_closed(0)
