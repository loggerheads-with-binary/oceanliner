"""Exhaustive example-based tests for the async API."""

import asyncio
import copy
import pickle
import sys

import pytest

import oceanliner as o


def ring(cap: int) -> int:
    """tokio rounds the broadcast ring up to a power of two."""
    return 1 << (cap - 1).bit_length()


# ── fan-out / lag matrix: subscribers x capacity x messages ──────────────────


@pytest.mark.parametrize("n_subs", [0, 1, 2, 5, 17])
@pytest.mark.parametrize("cap", [1, 2, 3, 4, 5, 8, 100])
@pytest.mark.parametrize("msgs", [0, 1, 3, 10, 33])
async def test_fanout_and_lag_matrix(name, n_subs, cap, msgs):
    subs = [o.async_subscriber(name, cap) for _ in range(n_subs)]
    pub = o.async_publisher(name, cap)
    assert [pub.publish_sync(bytes([i])) for i in range(msgs)] == [n_subs] * msgs
    r = ring(cap)
    for s in subs:
        if msgs > r:
            with pytest.raises(o.SubscriberLagError) as ei:
                await s.recv()
            assert ei.value.lagged_by == msgs - r
        got = s.drain()
        assert got == [bytes([i]) for i in range(max(0, msgs - r), msgs)]


@pytest.mark.parametrize("cap", [1, 2, 3, 4, 7, 8])
async def test_lag_recovery_modes(name, cap):
    """After a lag error the subscriber may keep reading (oldest retained) or resubscribe (head)."""
    r = ring(cap)
    a, b = o.async_subscriber(name, cap), o.async_subscriber(name, cap)
    pub = o.async_publisher(name, cap)
    for i in range(r + 3):
        pub.publish_sync(bytes([i]))
    with pytest.raises(o.SubscriberLagError) as e1:
        await a.recv()
    with pytest.raises(o.SubscriberLagError):
        await b.recv()
    assert e1.value.lagged_by == 3
    assert await a.recv() == bytes([3])  # continues at the oldest retained message
    b.resubscribe()
    assert b.drain() == []  # jumped to head
    pub.publish_sync(b"new")
    assert await b.recv() == b"new"


@pytest.mark.parametrize("first", ["publisher", "subscriber"])
@pytest.mark.parametrize("c1,c2", [(2, 512), (512, 2), (4, 4)])
async def test_capacity_first_attach_wins(name, first, c1, c2):
    a = (o.async_publisher if first == "publisher" else o.async_subscriber)(name, c1)
    b = (o.async_subscriber if first == "publisher" else o.async_publisher)(name, c2)
    sub, pub = (b, a) if first == "publisher" else (a, b)
    for _ in range(ring(c1) + 1):
        pub.publish_sync(b"x")
    with pytest.raises(o.SubscriberLagError):
        await sub.recv()


async def test_capacity_resets_after_name_is_garbage_collected(name):
    pub = o.async_publisher(name, 2)
    del pub
    sub, pub = o.async_subscriber(name, 64), o.async_publisher(name, 2)
    for _ in range(40):
        pub.publish_sync(b"x")
    assert len(sub.drain()) == 40  # ring is 64 now: the old capacity is gone with the old slot


# ── awaitable behaviour ──────────────────────────────────────────────────────


@pytest.mark.parametrize("n", [1, 10, 100])
async def test_await_publish_returns_receiver_count(name, n):
    subs = [o.async_subscriber(name) for _ in range(n)]  # noqa: F841
    pub = o.async_publisher(name)
    assert await pub.publish(b"x") == n


async def test_publish_awaitable_is_lazy_until_awaited(name):
    sub, pub = o.async_subscriber(name), o.async_publisher(name)
    aw = pub.publish(b"x")
    await asyncio.sleep(0.02)
    assert await aw == 1


async def test_recv_waits_for_data(name):
    sub, pub = o.async_subscriber(name), o.async_publisher(name)
    t = asyncio.ensure_future(sub.recv())
    await asyncio.sleep(0.02)
    assert not t.done()
    pub.publish_sync(b"hello")
    assert await asyncio.wait_for(t, 2) == b"hello"


async def test_many_concurrent_subscribers_each_get_every_message(name):
    n_subs, n_msgs = 50, 100
    subs = [o.async_subscriber(name, 256) for _ in range(n_subs)]
    pub = o.async_publisher(name, 256)

    async def consume(s):
        return [await s.recv() for _ in range(n_msgs)]

    tasks = [asyncio.ensure_future(consume(s)) for s in subs]
    await asyncio.sleep(0)
    for i in range(n_msgs):
        await pub.publish(i.to_bytes(2, "big"))
    res = await asyncio.wait_for(asyncio.gather(*tasks), 10)
    assert all(r == [i.to_bytes(2, "big") for i in range(n_msgs)] for r in res)


async def test_async_for_break_then_resume(name):
    sub, pub = o.async_subscriber(name), o.async_publisher(name)
    for i in range(5):
        pub.publish_sync(bytes([i]))
    seen = []
    async for m in sub:
        seen.append(m)
        if len(seen) == 2:
            break
    assert seen == [b"\x00", b"\x01"] and sub.drain() == [b"\x02", b"\x03", b"\x04"]


async def test_async_for_ends_on_close_after_draining(name):
    sub, pub = o.async_subscriber(name), o.async_publisher(name)
    for i in range(3):
        pub.publish_sync(bytes([i]))
    o.async_close(name)
    assert [m async for m in sub] == [b"\x00", b"\x01", b"\x02"]


# ── cancellation: the barrier ────────────────────────────────────────────────


@pytest.mark.parametrize("how", ["wait_for", "timeout_cm", "task_cancel"])
@pytest.mark.parametrize("then", ["drain", "queue_depth", "detach", "resubscribe", "recv"])
async def test_state_is_exact_immediately_after_a_cancelled_recv(name, how, then):
    for _ in range(25):  # the race was ~1-in-100: hammer it
        sub, pub = o.async_subscriber(name), o.async_publisher(name)
        if how == "wait_for":
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(sub.recv(), 0.001)
        elif how == "timeout_cm":
            if sys.version_info < (3, 11):
                pytest.skip("asyncio.timeout needs Python 3.11+")
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(0.001):
                    await sub.recv()
        else:
            t = asyncio.ensure_future(sub.recv())
            await asyncio.sleep(0.001)
            t.cancel()
            with pytest.raises(asyncio.CancelledError):
                await t
        pub.publish_sync(b"x")
        if then == "drain":
            assert sub.drain() == [b"x"]
        elif then == "queue_depth":
            assert sub.queue_depth == 1
        elif then == "detach":
            sub.detach()
            assert pub.subscriber_count == 0
        elif then == "resubscribe":
            sub.resubscribe()
            assert sub.queue_depth == 0
        else:
            assert await asyncio.wait_for(sub.recv(), 1) == b"x"
        sub.detach()
        pub.detach()


# ── handle state x method tables ─────────────────────────────────────────────

SUB_STATES = ["empty", "data", "detached", "closed_empty", "closed_data"]


def _sub_state(name, state):
    pub = o.async_publisher(name)
    sub = o.async_subscriber(name)
    if state in ("data", "closed_data"):
        pub.publish_sync(b"1")
        pub.publish_sync(b"2")
    if state == "detached":
        sub.detach()
    if state.startswith("closed"):
        o.async_close(name)
    return pub, sub


@pytest.mark.parametrize("state", SUB_STATES)
async def test_subscriber_state_x_recv(name, state):
    _, sub = _sub_state(name, state)
    if state in ("data", "closed_data"):
        assert await sub.recv() == b"1" and await sub.recv() == b"2"
    if state in ("detached", "closed_empty", "closed_data"):
        with pytest.raises(o.ChannelClosedError):
            await sub.recv()
    else:
        with pytest.raises(asyncio.TimeoutError):
            await asyncio.wait_for(sub.recv(), 0.02)


@pytest.mark.parametrize("state", SUB_STATES)
async def test_subscriber_state_x_drain_depth_and_idempotent_detach(name, state):
    _, sub = _sub_state(name, state)
    depth = 2 if state in ("data", "closed_data") else 0
    assert sub.queue_depth == depth
    assert sub.drain() == ([b"1", b"2"] if depth else [])
    assert sub.drain() == [] and sub.queue_depth == 0
    assert sub.name == name and name in repr(sub)
    sub.detach()
    sub.detach()
    async with sub:
        pass


@pytest.mark.parametrize("state", SUB_STATES)
async def test_subscriber_state_x_resubscribe(name, state):
    _, sub = _sub_state(name, state)
    if state == "detached":
        with pytest.raises(o.ChannelClosedError):
            sub.resubscribe()
    else:
        sub.resubscribe()
        assert sub.drain() == []


@pytest.mark.parametrize("state,alive", [("fresh", True), ("detached", False), ("closed", False), ("reopened", False)])
@pytest.mark.parametrize("sync_variant", [False, True])
async def test_publisher_state_x_publish(name, state, alive, sync_variant):
    sub = o.async_subscriber(name)
    pub = o.async_publisher(name)
    if state == "detached":
        pub.detach()
    elif state in ("closed", "reopened"):
        o.async_close(name)
        if state == "reopened":
            o.async_reopen(name)
    call = (lambda: pub.publish_sync(b"x")) if sync_variant else (lambda: pub.publish(b"x"))
    if alive:
        assert (call() if sync_variant else await call()) == 1
    elif sync_variant:
        with pytest.raises(o.ChannelClosedError):
            call()
    else:
        with pytest.raises(o.ChannelClosedError):
            await call()
    assert pub.name == name and name in repr(pub)
    assert isinstance(pub.subscriber_count, int)
    del sub


@pytest.mark.parametrize("n_pubs", [0, 1, 2])
@pytest.mark.parametrize("n_subs", [0, 1, 2])
async def test_name_lives_while_any_handle_lives(name, n_pubs, n_subs):
    handles = [o.async_publisher(name) for _ in range(n_pubs)] + [o.async_subscriber(name) for _ in range(n_subs)]
    assert (name in o.async_list_channels()) == bool(handles)
    while handles:
        handles.pop()
        assert (name in o.async_list_channels()) == bool(handles)


# ── names / args ─────────────────────────────────────────────────────────────


@pytest.mark.parametrize("nm", ["a", "ünï", "日本語", "😀", "x" * 5000, "a b"], ids=lambda s: repr(s)[:12])
async def test_names(nm):
    sub, pub = o.async_subscriber(nm), o.async_publisher(nm)
    assert await pub.publish(b"x") == 1 and await sub.recv() == b"x"


@pytest.mark.parametrize("fn", ["async_publisher", "async_subscriber", "async_close"])
async def test_bad_names(fn):
    with pytest.raises(ValueError):
        getattr(o, fn)("")
    for bad in (None, 1, b"x"):
        with pytest.raises(TypeError):
            getattr(o, fn)(bad)


@pytest.mark.parametrize("fn", ["async_publisher", "async_subscriber"])
@pytest.mark.parametrize("cap,exc", [(0, ValueError), (-1, OverflowError), (1.5, TypeError), ("3", TypeError)])
async def test_bad_capacity(name, fn, cap, exc):
    with pytest.raises(exc):
        getattr(o, fn)(name, cap)


@pytest.mark.parametrize("bad", ["text", bytearray(b"a"), None, 1], ids=["str", "bytearray", "None", "int"])
async def test_non_bytes_payload(name, bad):
    pub = o.async_publisher(name)
    with pytest.raises(TypeError):
        pub.publish_sync(bad)
    with pytest.raises(TypeError):
        await pub.publish(bad)


@pytest.mark.parametrize("size", [0, 1, 255, 65536, 1 << 20])
async def test_payload_sizes(name, size):
    sub, pub = o.async_subscriber(name), o.async_publisher(name)
    data = bytes(i % 251 for i in range(size))
    await pub.publish(data)
    got = await sub.recv()
    assert got == data and type(got) is bytes


@pytest.mark.parametrize("make", [lambda n: o.async_publisher(n), lambda n: o.async_subscriber(n)], ids=["pub", "sub"])
@pytest.mark.parametrize("op", [pickle.dumps, copy.copy, copy.deepcopy])
async def test_handles_cannot_be_pickled_or_copied(name, make, op):
    with pytest.raises(TypeError):
        op(make(name))


# ── close / reopen / sweep ───────────────────────────────────────────────────


@pytest.mark.parametrize("adv", [0, 1, 2, 3])
@pytest.mark.parametrize("older", [0.0, 0.5, 1.5, 2.5])
async def test_sweep_matrix(name, adv, older):
    o.async_close(name)
    o._advance_clock(adv)
    assert (o.async_sweep_closed(older) >= 1) == (adv >= older)


@pytest.mark.parametrize("before", ["unknown", "pub", "sub", "both", "closed"])
async def test_close_from_every_state(name, before):
    hs = []
    if before in ("pub", "both"):
        hs.append(o.async_publisher(name))
    if before in ("sub", "both"):
        hs.append(o.async_subscriber(name))
    if before == "closed":
        o.async_close(name)
    o.async_close(name)
    assert name in o.async_list_closed() and name not in o.async_list_channels()
    for f in (o.async_publisher, o.async_subscriber):
        with pytest.raises(o.ChannelClosedError):
            f(name)


async def test_reopen_gives_a_fresh_generation(name):
    old_pub, old_sub = o.async_publisher(name), o.async_subscriber(name)
    o.async_close(name)
    assert o.async_reopen(name) is True and o.async_reopen(name) is False
    sub, pub = o.async_subscriber(name), o.async_publisher(name)
    assert await pub.publish(b"x") == 1 and await sub.recv() == b"x"
    with pytest.raises(o.ChannelClosedError):
        old_pub.publish_sync(b"y")
    with pytest.raises(o.ChannelClosedError):
        await old_sub.recv()


async def test_close_wakes_every_blocked_receiver(name):
    subs = [o.async_subscriber(name) for _ in range(20)]
    tasks = [asyncio.ensure_future(s.recv()) for s in subs]
    await asyncio.sleep(0.02)
    o.async_close(name)
    res = await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), 2)
    assert all(isinstance(r, o.ChannelClosedError) for r in res)


# ── raise_on_publishers_gone: history x queue ────────────────────────────────

HISTORY = {"never": False, "one_left": True, "two_one_left": False, "two_both_left": True, "left_then_back": False}


@pytest.mark.parametrize("watch", [False, True])
@pytest.mark.parametrize("h", list(HISTORY))
@pytest.mark.parametrize("queued", [False, True])
async def test_publishers_gone_matrix(name, watch, h, queued):
    sub = o.async_subscriber(name, raise_on_publishers_gone=watch)
    n = {"never": 0, "one_left": 1, "two_one_left": 2, "two_both_left": 2, "left_then_back": 1}[h]
    ps = [o.async_publisher(name) for _ in range(n)]
    if queued and ps:
        ps[0].publish_sync(b"q")
    keep = ps
    if h in ("one_left", "two_one_left"):
        ps[0].detach()
    elif h == "two_both_left":
        [p.detach() for p in ps]
    elif h == "left_then_back":
        ps[0].detach()
        keep = [o.async_publisher(name)]  # noqa: F841
    if queued and ps:
        assert await sub.recv() == b"q"  # backlog first
    if watch and HISTORY[h]:
        with pytest.raises(o.PublishersGoneError):
            await asyncio.wait_for(sub.recv(), 2)
    with pytest.raises(asyncio.TimeoutError):  # edge-triggered: afterwards it just waits
        await asyncio.wait_for(sub.recv(), 0.02)


async def test_gone_wakes_a_blocked_recv_for_each_watcher_only(name):
    w1, w2 = o.async_subscriber(name, raise_on_publishers_gone=True), o.async_subscriber(name, raise_on_publishers_gone=True)
    plain = o.async_subscriber(name)
    pub = o.async_publisher(name)
    tasks = [asyncio.ensure_future(s.recv()) for s in (w1, w2, plain)]
    await asyncio.sleep(0.02)
    pub.detach()
    res = await asyncio.wait_for(asyncio.gather(*tasks[:2], return_exceptions=True), 2)
    assert all(isinstance(r, o.PublishersGoneError) for r in res)
    await asyncio.sleep(0.02)
    assert not tasks[2].done()
    tasks[2].cancel()


async def test_gone_is_not_raised_by_close(name):
    sub = o.async_subscriber(name, raise_on_publishers_gone=True)
    pub = o.async_publisher(name)
    o.async_close(name)
    pub.detach()
    with pytest.raises(o.ChannelClosedError):
        await sub.recv()


# ── sync/async isolation ─────────────────────────────────────────────────────


@pytest.mark.parametrize("op", ["close", "reopen", "sweep", "list"])
async def test_registries_are_isolated(name, op):
    s, a = o.subscriber(name), o.async_subscriber(name)
    assert name in o.list_channels() and name in o.async_list_channels()
    if op == "close":
        o.close(name)
        assert name in o.list_closed() and name not in o.async_list_closed() and name in o.async_list_channels()
    elif op == "reopen":
        o.async_close(name)
        assert o.reopen(name) is False and o.async_reopen(name) is True
    elif op == "sweep":
        o.async_close(name)
        o.async_sweep_closed(0)
        assert name in o.list_channels()
    else:
        o.close(name)
        o.async_close(name)
        assert name in o.list_closed() and name in o.async_list_closed()
    del s, a
