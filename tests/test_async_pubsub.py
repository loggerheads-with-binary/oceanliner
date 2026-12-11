import asyncio

import pytest

import oceanliner as o


async def test_async_basic_fanout(name):
    subs = [o.async_subscriber(name) for _ in range(3)]
    pub = o.async_publisher(name)
    assert await pub.publish(b"hi") == 3
    assert [await s.recv() for s in subs] == [b"hi"] * 3


async def test_async_for_and_close_ends_iteration(name):
    sub = o.async_subscriber(name)
    pub = o.async_publisher(name)

    async def produce():
        for i in range(5):
            await pub.publish(str(i).encode())
        o.async_close(name)

    got = []

    async def consume():
        async for m in sub:
            got.append(m)

    await asyncio.gather(consume(), produce())
    assert got == [b"0", b"1", b"2", b"3", b"4"]


async def test_sync_and_async_are_isolated(name):
    sync_sub = o.subscriber(name)
    asub = o.async_subscriber(name)
    o.async_publisher(name).publish_sync(b"a")
    o.publisher(name).publish(b"s")
    assert sync_sub.drain() == [b"s"]
    assert asub.drain() == [b"a"]
    o.close(name)  # closing one side leaves the other open
    assert o.async_publisher(name).publish_sync(b"still open") == 1


async def test_lag_error_then_resubscribe(name):
    sub = o.async_subscriber(name, capacity=4)
    pub = o.async_publisher(name)
    for i in range(10):
        pub.publish_sync(str(i).encode())
    with pytest.raises(o.SubscriberLagError) as ei:
        await sub.recv()
    assert ei.value.lagged_by == 6
    sub.resubscribe()
    assert sub.drain() == []
    pub.publish_sync(b"new")
    assert await sub.recv() == b"new"


async def test_concurrent_publishers(name):
    sub = o.async_subscriber(name, capacity=2000)
    a, b = o.async_publisher(name), o.async_publisher(name)

    async def burst(p):
        for _ in range(500):
            await p.publish(b"m")

    await asyncio.gather(burst(a), burst(b))
    assert len(sub.drain()) == 1000


async def test_context_managers(name):
    async with o.async_subscriber(name) as sub:
        async with o.async_publisher(name) as pub:
            assert pub.subscriber_count == 1
            await pub.publish(b"x")
        assert await sub.recv() == b"x"
    assert o.async_publisher(name).subscriber_count == 0


async def test_publish_sync_fastpath_and_no_subscribers(name):
    pub = o.async_publisher(name)
    assert pub.publish_sync(b"x") == 0
    sub = o.async_subscriber(name)
    assert pub.publish_sync(b"y") == 1
    assert sub.queue_depth == 1


async def test_capacity_first_wins(name):
    pub = o.async_publisher(name, capacity=2)
    sub = o.async_subscriber(name, capacity=512)  # ignored: ring is 2
    for _ in range(5):
        pub.publish_sync(b"m")
    with pytest.raises(o.SubscriberLagError):
        await sub.recv()


async def test_gc_and_list(name):
    sub = o.async_subscriber(name)
    assert name in o.async_list_channels()
    del sub
    assert name not in o.async_list_channels()


# ── close / reopen / sweep ────────────────────────────────────────────────────


async def test_close_drains_then_raises(name):
    sub = o.async_subscriber(name)
    pub = o.async_publisher(name)
    pub.publish_sync(b"1")
    o.async_close(name)
    assert await sub.recv() == b"1"
    with pytest.raises(o.ChannelClosedError):
        await sub.recv()
    with pytest.raises(o.ChannelClosedError):
        pub.publish_sync(b"x")
    with pytest.raises(o.ChannelClosedError):
        await pub.publish(b"x")
    with pytest.raises(o.ChannelClosedError):
        o.async_subscriber(name)
    with pytest.raises(o.ChannelClosedError):
        o.async_publisher(name)


async def test_close_wakes_blocked_recv(name):
    sub = o.async_subscriber(name)
    task = asyncio.ensure_future(sub.recv())
    await asyncio.sleep(0.05)
    o.async_close(name)
    with pytest.raises(o.ChannelClosedError):
        await asyncio.wait_for(task, 2)


async def test_close_unknown_name_and_reopen_and_sweep(name):
    o.async_close(name)
    assert name in o.async_list_closed()
    assert o.async_reopen(name) is True
    assert o.async_reopen(name) is False
    o.async_subscriber(name)
    o.async_close(name)
    assert o.async_sweep_closed(3600) == 0
    await asyncio.sleep(0.03)
    assert o.async_sweep_closed(0.01) >= 1
    assert name not in o.async_list_closed()


async def test_reopen_leaves_old_handles_dead(name):
    old = o.async_publisher(name)
    o.async_close(name)
    o.async_reopen(name)
    new_sub = o.async_subscriber(name)
    with pytest.raises(o.ChannelClosedError):
        old.publish_sync(b"x")
    o.async_publisher(name).publish_sync(b"ok")
    assert await new_sub.recv() == b"ok"


# ── raise_on_publishers_gone ──────────────────────────────────────────────────


async def test_gone_raises_after_backlog(name):
    sub = o.async_subscriber(name, raise_on_publishers_gone=True)
    pub = o.async_publisher(name)
    pub.publish_sync(b"1")
    pub.detach()
    assert await sub.recv() == b"1"
    with pytest.raises(o.PublishersGoneError):
        await asyncio.wait_for(sub.recv(), 2)
    with pytest.raises(asyncio.TimeoutError):  # edge-triggered: waits afterwards
        await asyncio.wait_for(sub.recv(), 0.05)


async def test_gone_wakes_blocked_recv(name):
    sub = o.async_subscriber(name, raise_on_publishers_gone=True)
    pub = o.async_publisher(name)
    task = asyncio.ensure_future(sub.recv())
    await asyncio.sleep(0.05)
    pub.detach()
    with pytest.raises(o.PublishersGoneError):
        await asyncio.wait_for(task, 2)


async def test_gone_not_raised_without_publisher_or_by_default(name):
    sub = o.async_subscriber(name, raise_on_publishers_gone=True)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(sub.recv(), 0.05)
    plain = o.async_subscriber(name)
    o.async_publisher(name).detach()
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(plain.recv(), 0.05)


async def test_gone_only_when_last_publisher_leaves(name):
    sub = o.async_subscriber(name, raise_on_publishers_gone=True)
    a, b = o.async_publisher(name), o.async_publisher(name)
    a.detach()
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(sub.recv(), 0.05)
    b.detach()
    with pytest.raises(o.PublishersGoneError):
        await asyncio.wait_for(sub.recv(), 2)
