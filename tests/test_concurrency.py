"""Real-thread tests: exactness under contention, wake-ups, races. Every blocking wait is bounded."""

import asyncio
import random
import threading
import time

import pytest

import oceanliner as o

pytestmark = pytest.mark.timeout(60)


def run_threads(targets, timeout=20):
    errs = []

    def wrap(f):
        def inner():
            try:
                f()
            except BaseException as e:  # noqa: BLE001
                errs.append(e)

        return inner

    ts = [threading.Thread(target=wrap(f), daemon=True) for f in targets]
    [t.start() for t in ts]
    [t.join(timeout) for t in ts]
    assert not any(t.is_alive() for t in ts), "thread hung"
    assert not errs, errs[:3]


@pytest.mark.parametrize("n_pubs,n_subs", [(1, 1), (2, 3), (4, 4), (8, 2), (1, 16), (16, 1)])
def test_exact_delivery_and_per_publisher_order(name, n_pubs, n_subs):
    per_pub = 500
    subs = [o.subscriber(name, n_pubs * per_pub) for _ in range(n_subs)]
    pubs = [o.publisher(name) for _ in range(n_pubs)]

    def produce(i):
        for k in range(per_pub):
            assert pubs[i].publish(i.to_bytes(2, "big") + k.to_bytes(4, "big")) == n_subs

    run_threads([lambda i=i: produce(i) for i in range(n_pubs)])
    for s in subs:
        msgs = s.drain()
        assert len(msgs) == n_pubs * per_pub and s.dropped == 0
        last = {}
        for m in msgs:
            p, k = int.from_bytes(m[:2], "big"), int.from_bytes(m[2:], "big")
            assert last.get(p, -1) == k - 1, "per-publisher order violated"
            last[p] = k


@pytest.mark.parametrize("cap", [1, 4])
def test_publish_wait_is_lossless_under_slow_consumers(name, cap):
    n_pubs, n_subs, per = 4, 3, 150
    subs = [o.subscriber(name, cap) for _ in range(n_subs)]
    pubs = [o.publisher(name) for _ in range(n_pubs)]
    got = [[] for _ in subs]

    def consume(i):
        for _ in range(n_pubs * per):
            got[i].append(subs[i].recv())
            if random.random() < 0.05:
                time.sleep(0.0005)

    def produce(p):
        for k in range(per):
            pubs[p].publish_wait(bytes([p]) + k.to_bytes(4, "big"))

    run_threads([lambda i=i: consume(i) for i in range(n_subs)] + [lambda p=p: produce(p) for p in range(n_pubs)])
    for g in got:
        assert len(g) == n_pubs * per
        for p in range(n_pubs):
            ks = [int.from_bytes(m[1:], "big") for m in g if m[0] == p]
            assert ks == list(range(per))
    assert all(s.dropped == 0 for s in subs)


def test_each_message_goes_to_exactly_one_of_many_receiving_threads(name):
    """Several threads on ONE subscriber compete for messages: none lost, none duplicated."""
    sub, pub = o.subscriber(name, 10_000), o.publisher(name)
    n, workers = 5000, 6
    seen, lock = [], threading.Lock()

    def work():
        while True:
            try:
                m = sub.recv()
            except o.ChannelClosedError:
                return
            with lock:
                seen.append(m)

    ts = [threading.Thread(target=work, daemon=True) for _ in range(workers)]
    [t.start() for t in ts]
    for i in range(n):
        pub.publish(i.to_bytes(4, "big"))
    while sub.queue_depth:
        time.sleep(0.001)
    o.close(name)
    [t.join(5) for t in ts]
    assert sorted(int.from_bytes(m, "big") for m in seen) == list(range(n))


@pytest.mark.parametrize("n", [1, 8, 64])
def test_close_wakes_all_blocked_receivers(name, n):
    subs = [o.subscriber(name) for _ in range(n)]
    out = []
    ready = threading.Barrier(n + 1)

    def rx(s):
        ready.wait()
        try:
            s.recv()
        except o.ChannelClosedError:
            out.append("closed")

    ts = [threading.Thread(target=rx, args=(s,), daemon=True) for s in subs]
    [t.start() for t in ts]
    ready.wait()
    time.sleep(0.05)
    o.close(name)
    [t.join(5) for t in ts]
    assert out == ["closed"] * n


@pytest.mark.parametrize("n", [1, 8, 64])
def test_publishers_gone_wakes_all_blocked_watchers(name, n):
    subs = [o.subscriber(name, raise_on_publishers_gone=True) for _ in range(n)]
    pub = o.publisher(name)
    out = []
    ready = threading.Barrier(n + 1)

    def rx(s):
        ready.wait()
        try:
            s.recv()
        except o.PublishersGoneError:
            out.append("gone")

    ts = [threading.Thread(target=rx, args=(s,), daemon=True) for s in subs]
    [t.start() for t in ts]
    ready.wait()
    time.sleep(0.05)
    pub.detach()
    [t.join(5) for t in ts]
    assert out == ["gone"] * n


def test_blocked_publish_wait_is_released_when_the_slow_subscriber_detaches(name):
    sub = o.subscriber(name, 1)
    pub = o.publisher(name)
    pub.publish(b"fill")
    res = []
    t = threading.Thread(target=lambda: res.append(pub.publish_wait(b"x")), daemon=True)
    t.start()
    time.sleep(0.05)
    assert t.is_alive()
    sub.detach()
    t.join(5)
    assert res == [0] and not t.is_alive()


def test_blocked_publish_wait_is_released_by_close(name):
    sub = o.subscriber(name, 1)
    pub = o.publisher(name)
    pub.publish(b"fill")
    res = []
    def blocked():
        try:
            res.append(pub.publish_wait(b"x", timeout_ms=3000))
        except o.OceanError as e:
            res.append(e)

    t = threading.Thread(target=blocked, daemon=True)
    t.start()
    time.sleep(0.05)
    t0 = time.perf_counter()
    o.close(name)
    t.join(5)
    assert not t.is_alive() and time.perf_counter() - t0 < 1  # released promptly, not at the 3 s timeout
    assert isinstance(res[0], o.ChannelClosedError)
    del sub


def test_publish_racing_close_is_atomic_per_message(name):
    """Every successful publish reaches every subscriber; none reaches anyone after close."""
    n_subs, n_pubs = 3, 4
    subs = [o.subscriber(name, 1_000_000) for _ in range(n_subs)]
    pubs = [o.publisher(name) for _ in range(n_pubs)]
    ok = [0] * n_pubs
    budget = 200_000  # per publisher: total stays under the 1M buffers, so nothing is ever skipped

    def produce(i):
        while ok[i] < budget:
            try:
                assert pubs[i].publish(b"x") == n_subs
                ok[i] += 1
            except o.ChannelClosedError:
                return

    ts = [threading.Thread(target=produce, args=(i,), daemon=True) for i in range(n_pubs)]
    [t.start() for t in ts]
    time.sleep(0.05)
    o.close(name)
    [t.join(5) for t in ts]
    assert not any(t.is_alive() for t in ts)
    for s in subs:
        assert len(s.drain()) == sum(ok)
        with pytest.raises(o.ChannelClosedError):
            s.try_recv()


def test_attach_detach_close_reopen_sweep_churn_leaves_nothing_behind(name):
    names = [f"{name}_{i}" for i in range(4)]
    allowed = (o.ChannelClosedError,)
    stop = time.monotonic() + 1.5

    def churn(seed):
        rng = random.Random(seed)
        mine = []
        while time.monotonic() < stop:
            nm = rng.choice(names)
            try:
                r = rng.random()
                if r < 0.25:
                    mine.append(o.publisher(nm))
                elif r < 0.5:
                    mine.append(o.subscriber(nm, rng.choice([1, 4, 64]), rng.random() < 0.5))
                elif r < 0.65 and mine:
                    h = mine.pop(rng.randrange(len(mine)))
                    h.detach() if rng.random() < 0.5 else None
                elif r < 0.8 and mine:
                    h = rng.choice(mine)
                    if hasattr(h, "publish"):
                        h.publish(b"x")
                    else:
                        h.try_recv()
                elif r < 0.85:
                    o.close(nm)
                elif r < 0.92:
                    o.reopen(nm)
                else:
                    o.sweep_closed(0)
            except allowed:
                pass
            except o.PublishersGoneError:
                pass

    run_threads([lambda s=s: churn(s) for s in range(8)])
    # all handles were dropped when the threads ended
    for n in names:
        o.reopen(n)
    assert not [n for n in o.list_channels() + o.list_closed() if n.startswith(name)]


def test_blocked_recv_in_one_thread_does_not_stall_python_in_another(name):
    """The GIL is released while blocked."""
    sub = o.subscriber(name)
    started = threading.Event()

    def block():
        started.set()
        try:
            sub.recv_timeout(400)
        except TimeoutError:
            pass

    t = threading.Thread(target=block, daemon=True)
    t.start()
    started.wait()
    t0, n = time.perf_counter(), 0
    while time.perf_counter() - t0 < 0.2:
        n += 1
    t.join(5)
    assert n > 50_000, f"main thread only managed {n} iterations while another thread blocked in recv"


def test_async_subscribers_fed_from_threads(name):
    n_threads, per = 4, 300

    async def main():
        sub = o.async_subscriber(name, 4096)
        pubs = [o.async_publisher(name, 4096) for _ in range(n_threads)]

        def produce(i):
            for k in range(per):
                pubs[i].publish_sync(bytes([i]) + k.to_bytes(4, "big"))

        ts = [threading.Thread(target=produce, args=(i,)) for i in range(n_threads)]
        [t.start() for t in ts]
        got = [await asyncio.wait_for(sub.recv(), 5) for _ in range(n_threads * per)]
        [t.join() for t in ts]
        for i in range(n_threads):
            assert [int.from_bytes(m[1:], "big") for m in got if m[0] == i] == list(range(per))

    asyncio.run(main())


def test_async_works_across_multiple_event_loops_in_sequence(name):
    async def one(round_):
        sub, pub = o.async_subscriber(name), o.async_publisher(name)
        await pub.publish(bytes([round_]))
        return await sub.recv()

    assert [asyncio.run(one(i)) for i in range(5)] == [bytes([i]) for i in range(5)]


def test_async_in_a_thread_with_its_own_loop(name):
    out = []

    def worker():
        async def go():
            sub, pub = o.async_subscriber(name), o.async_publisher(name)
            await pub.publish(b"t")
            out.append(await sub.recv())

        asyncio.run(go())

    run_threads([worker])
    assert out == [b"t"]


@pytest.mark.slow
def test_soak_one_million_messages(name):
    n = 1_000_000
    subs = [o.subscriber(name, 4096) for _ in range(4)]
    pub = o.publisher(name)
    counts = [0] * 4

    def consume(i):
        for _ in range(n):
            subs[i].recv()
            counts[i] += 1

    ts = [threading.Thread(target=consume, args=(i,), daemon=True) for i in range(4)]
    [t.start() for t in ts]
    for _ in range(n):
        pub.publish_wait(b"x" * 32)
    [t.join(120) for t in ts]
    assert counts == [n] * 4
