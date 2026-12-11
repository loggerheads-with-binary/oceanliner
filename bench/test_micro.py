"""pytest-benchmark micro-benchmarks (statistics + regression compare + SVG histogram).

    pytest bench/test_micro.py --benchmark-histogram=bench/results/hist --benchmark-autosave
    pytest bench/test_micro.py --benchmark-compare --benchmark-compare-fail=mean:20%
"""

import os

os.environ.setdefault("OCEANLINER_LOG", "off")

import pytest

import oceanliner as o

DATA = b"x" * 64


@pytest.mark.parametrize("n_subs", [0, 1, 4, 16])
def test_publish(benchmark, n_subs):
    subs = [o.subscriber("mb", 1 << 20) for _ in range(n_subs)]
    pub = o.publisher("mb")
    benchmark.pedantic(pub.publish, args=(DATA,), rounds=200, iterations=500)
    for s in subs:
        s.drain()


def test_publish_then_recv_roundtrip(benchmark):
    sub, pub = o.subscriber("mb2"), o.publisher("mb2")

    def rt():
        pub.publish(DATA)
        return sub.recv()

    benchmark(rt)


def test_try_recv_empty(benchmark):
    sub = o.subscriber("mb3")
    benchmark(sub.try_recv)


def test_async_publish_sync(benchmark):
    sub, pub = o.async_subscriber("mb4", 1 << 16), o.async_publisher("mb4", 1 << 16)
    benchmark.pedantic(pub.publish_sync, args=(DATA,), rounds=100, iterations=500)
    sub.drain()


def test_attach_detach(benchmark):
    keep = o.subscriber("mb5")  # noqa: F841
    benchmark(lambda: o.publisher("mb5"))
