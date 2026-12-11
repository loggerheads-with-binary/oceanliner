"""Object channels: any Python object, by reference (sync and async)."""

import asyncio
import copy
import queue
import threading
import time

import pytest

import oceanliner as o


class Thing:
    def __init__(self, v=0):
        self.v = v


# ── sync ──────────────────────────────────────────────────────────────────────


def test_same_object_by_reference_fanout(name):
    subs = [o.object_subscriber(name) for _ in range(3)]
    pub = o.object_publisher(name)
    t = Thing()
    assert pub.publish(t) == 3
    assert all(s.recv() is t for s in subs)  # shared: `is` holds, nothing pickled


def test_unpicklable_objects_pass(name):
    sub, pub = o.object_subscriber(name), o.object_publisher(name)
    lock, gen, fn = threading.Lock(), (i for i in range(3)), lambda: 7
    for obj in (lock, gen, fn):
        pub.publish(obj)
        assert sub.recv() is obj


def test_none_is_a_valid_object_and_try_recv_raises_empty(name):
    sub, pub = o.object_subscriber(name), o.object_publisher(name)
    with pytest.raises(queue.Empty):
        sub.try_recv()
    pub.publish(None)
    assert sub.try_recv() is None
    assert sub.drain() == []
    pub.publish(None)
    pub.publish(None)
    assert sub.drain() == [None, None]


def test_all_receive_modes_and_iteration(name):
    sub, pub = o.object_subscriber(name), o.object_publisher(name)
    pub.publish(1)
    assert sub.recv_timeout(100) == 1
    with pytest.raises(TimeoutError):
        sub.recv_timeout(10)
    for i in range(3):
        pub.publish(i)
    o.object_close(name)
    assert list(sub) == [0, 1, 2]
    with pytest.raises(o.ChannelClosedError):
        sub.recv()


def test_copier_gives_each_subscriber_its_own_copy(name):
    plain = o.object_subscriber(name)
    copying = o.object_subscriber(name, copier=copy.deepcopy)
    t = Thing(1)
    o.object_publisher(name).publish(t)
    assert plain.recv() is t
    c = copying.recv()
    assert c is not t and c.v == 1


def test_copier_error_propagates_and_bad_copier_rejected(name):
    def boom(_):
        raise ZeroDivisionError

    sub = o.object_subscriber(name, copier=boom)
    pub = o.object_publisher(name)
    pub.publish(1)
    pub.publish(2)
    with pytest.raises(ZeroDivisionError):
        sub.recv()
    assert sub.queue_depth == 1  # that message was consumed; the next one is intact
    with pytest.raises(TypeError):
        o.object_subscriber(name, copier=42)


def test_bytes_and_object_namespaces_are_isolated(name):
    bsub, osub = o.subscriber(name), o.object_subscriber(name)
    o.publisher(name).publish(b"b")
    o.object_publisher(name).publish("obj")
    assert bsub.drain() == [b"b"] and osub.drain() == ["obj"]
    o.object_close(name)
    assert o.publisher(name).publish(b"still open") == 1


def test_slow_subscriber_skipped_publish_wait_lossless(name):
    slow = o.object_subscriber(name, capacity=1)
    pub = o.object_publisher(name)
    assert pub.publish("a") == 1 and pub.publish("b") == 0 and slow.dropped == 1
    with pytest.raises(TimeoutError):
        pub.publish_wait("c", timeout_ms=20)
    assert slow.recv() == "a"
    assert pub.publish_wait("d", timeout_ms=500) == 1


def test_object_close_reopen_sweep_and_lists(name):
    sub = o.object_subscriber(name)
    pub = o.object_publisher(name)
    assert name in o.object_list_channels() and name not in o.list_channels()
    o.object_close(name)
    assert name in o.object_list_closed()
    with pytest.raises(o.ChannelClosedError):
        pub.publish(1)
    with pytest.raises(o.ChannelClosedError):
        o.object_subscriber(name)
    assert o.object_reopen(name) is True
    o.object_subscriber(name)
    o.object_close(name)
    assert o.object_sweep_closed(0) >= 1
    del sub


def test_publishers_gone(name):
    sub = o.object_subscriber(name, raise_on_publishers_gone=True)
    pub = o.object_publisher(name)
    pub.publish("x")
    pub.detach()
    assert sub.recv() == "x"
    with pytest.raises(o.PublishersGoneError):
        sub.recv_timeout(500)


def test_queued_objects_are_released_with_the_subscriber(name):
    import gc
    import weakref

    t = Thing()
    ref = weakref.ref(t)
    sub = o.object_subscriber(name)
    o.object_publisher(name).publish(t)
    del t
    assert ref() is not None
    del sub
    gc.collect()
    assert ref() is None


def test_blocking_recv_wakes_on_publish(name):
    sub, pub = o.object_subscriber(name), o.object_publisher(name)
    got = []
    th = threading.Thread(target=lambda: got.append(sub.recv()))
    th.start()
    time.sleep(0.05)
    pub.publish({"k": 1})
    th.join(2)
    assert got == [{"k": 1}]


# ── async ─────────────────────────────────────────────────────────────────────


async def test_async_same_object_fanout_and_none(name):
    subs = [o.async_object_subscriber(name) for _ in range(2)]
    pub = o.async_object_publisher(name)
    t = Thing()
    assert await pub.publish(t) == 2
    assert [await s.recv() for s in subs] == [t, t] and (await asyncio.sleep(0, None)) is None
    pub.publish_sync(None)
    assert await subs[0].recv() is None
    assert subs[1].drain() == [None]


async def test_async_for_ends_on_close_and_unpicklable(name):
    sub, pub = o.async_object_subscriber(name), o.async_object_publisher(name)
    gen = (i for i in range(2))
    await pub.publish(gen)
    await pub.publish("x")
    o.async_object_close(name)
    got = [m async for m in sub]
    assert got[0] is gen and got[1] == "x"


async def test_async_copier(name):
    plain = o.async_object_subscriber(name)
    copying = o.async_object_subscriber(name, copier=copy.deepcopy)
    t = Thing(5)
    o.async_object_publisher(name).publish_sync(t)
    assert await plain.recv() is t
    c = await copying.recv()
    assert c is not t and c.v == 5
    with pytest.raises(TypeError):
        o.async_object_subscriber(name, copier="nope")


async def test_async_blocked_recv_woken_and_lag(name):
    sub = o.async_object_subscriber(name, capacity=2)
    pub = o.async_object_publisher(name)
    task = asyncio.ensure_future(sub.recv())
    await asyncio.sleep(0.02)
    pub.publish_sync("wake")
    assert await asyncio.wait_for(task, 2) == "wake"
    for i in range(5):
        pub.publish_sync(i)
    with pytest.raises(o.SubscriberLagError):
        await sub.recv()
    sub.resubscribe()
    assert sub.drain() == []


async def test_async_cancelled_recv_then_drain_sees_true_state(name):
    sub, pub = o.async_object_subscriber(name), o.async_object_publisher(name)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(sub.recv(), 0.02)
    pub.publish_sync("a")
    assert sub.drain() == ["a"]


async def test_async_namespaces_close_and_gone(name):
    bsub = o.async_subscriber(name)
    sub = o.async_object_subscriber(name, raise_on_publishers_gone=True)
    pub = o.async_object_publisher(name)
    pub.publish_sync("x")
    pub.detach()
    assert bsub.drain() == []  # bytes side never saw it
    assert await sub.recv() == "x"
    with pytest.raises(o.PublishersGoneError):
        await asyncio.wait_for(sub.recv(), 2)
    o.async_object_close(name)
    assert name in o.async_object_list_closed() and name not in o.async_list_closed()
    with pytest.raises(o.ChannelClosedError):
        o.async_object_publisher(name)
    assert o.async_object_reopen(name) is True
    assert o.async_object_sweep_closed(0) == 0


async def test_async_context_managers(name):
    async with o.async_object_subscriber(name) as sub:
        async with o.async_object_publisher(name) as pub:
            await pub.publish([1, 2])
        assert await sub.recv() == [1, 2]
