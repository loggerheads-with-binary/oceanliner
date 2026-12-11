import threading
import time

import pytest

import oceanliner as o


def test_basic_fanout(name):
    subs = [o.subscriber(name) for _ in range(3)]
    pub = o.publisher(name)
    assert pub.publish(b"hi") == 3
    assert [s.recv() for s in subs] == [b"hi"] * 3


def test_late_subscriber_misses(name):
    pub = o.publisher(name)
    early = o.subscriber(name)
    pub.publish(b"1")
    late = o.subscriber(name)
    pub.publish(b"2")
    assert early.drain() == [b"1", b"2"]
    assert late.drain() == [b"2"]


def test_subscriber_before_publisher_waits(name):
    sub = o.subscriber(name)
    with pytest.raises(TimeoutError):
        sub.recv_timeout(20)
    o.publisher(name).publish(b"x")
    assert sub.recv() == b"x"


def test_no_subscribers(name):
    pub = o.publisher(name)
    assert pub.publish(b"x") == 0
    assert pub.publish_wait(b"x") == 0


def test_slow_subscriber_skipped_and_counted(name):
    slow = o.subscriber(name, capacity=2)
    fast = o.subscriber(name)
    pub = o.publisher(name)
    sent = [pub.publish(b"m") for _ in range(4)]
    assert sent == [2, 2, 1, 1]
    assert slow.dropped == 2 and fast.dropped == 0
    assert slow.queue_depth == 2 and fast.queue_depth == 4


def test_publish_wait_blocks_until_drained(name):
    sub = o.subscriber(name, capacity=1)
    pub = o.publisher(name)
    pub.publish(b"1")
    done = []
    t = threading.Thread(target=lambda: done.append(pub.publish_wait(b"2")))
    t.start()
    time.sleep(0.1)
    assert not done
    assert sub.recv() == b"1"
    t.join(2)
    assert done == [1] and sub.recv() == b"2"


def test_publish_wait_timeout(name):
    sub = o.subscriber(name, capacity=1)
    pub = o.publisher(name)
    pub.publish(b"1")
    with pytest.raises(TimeoutError):
        pub.publish_wait(b"2", timeout_ms=30)
    assert sub.drain() == [b"1"]


def test_multiple_publishers(name):
    sub = o.subscriber(name)
    a, b = o.publisher(name), o.publisher(name)
    a.publish(b"a")
    b.publish(b"b")
    assert sub.drain() == [b"a", b"b"]


def test_cross_module_attach(name):
    def producer():
        o.publisher(name).publish(b"x")

    sub = o.subscriber(name)
    producer()
    assert sub.recv() == b"x"


def test_context_managers_detach(name):
    with o.subscriber(name) as sub:
        with o.publisher(name) as pub:
            assert pub.subscriber_count == 1
            pub.publish(b"x")
        assert sub.recv() == b"x"
    assert o.publisher(name).subscriber_count == 0


def test_gc_removes_unused_names(name):
    sub = o.subscriber(name)
    assert name in o.list_channels()
    del sub
    assert name not in o.list_channels()


def test_empty_name_and_capacity_rejected(name):
    with pytest.raises(ValueError):
        o.publisher("")
    with pytest.raises(ValueError):
        o.subscriber(name, capacity=0)


# ── close / reopen / sweep ────────────────────────────────────────────────────


def test_close_drains_then_ends_iteration(name):
    sub = o.subscriber(name)
    o.publisher(name).publish(b"1")
    o.close(name)
    assert list(sub) == [b"1"]
    with pytest.raises(o.ChannelClosedError):
        sub.recv()


def test_close_wakes_blocked_receiver(name):
    sub = o.subscriber(name)
    errs = []

    def rx():
        try:
            sub.recv()
        except o.ChannelClosedError as e:
            errs.append(e)

    t = threading.Thread(target=rx)
    t.start()
    time.sleep(0.05)
    o.close(name)
    t.join(2)
    assert len(errs) == 1


def test_close_blocks_attach_and_publish(name):
    pub = o.publisher(name)
    o.close(name)
    with pytest.raises(o.ChannelClosedError):
        pub.publish(b"x")
    with pytest.raises(o.ChannelClosedError):
        pub.publish_wait(b"x")
    with pytest.raises(o.ChannelClosedError):
        o.publisher(name)
    with pytest.raises(o.ChannelClosedError):
        o.subscriber(name)


def test_close_unknown_name_leaves_tombstone(name):
    o.close(name)
    assert name in o.list_closed() and name not in o.list_channels()
    with pytest.raises(o.ChannelClosedError):
        o.subscriber(name)


def test_close_is_idempotent(name):
    o.close(name)
    o.close(name)
    assert o.list_closed().count(name) == 1


def test_reopen(name):
    old_pub = o.publisher(name)
    old_sub = o.subscriber(name)
    o.close(name)
    assert o.reopen(name) is True
    assert o.reopen(name) is False
    new_sub = o.subscriber(name)
    o.publisher(name).publish(b"x")
    assert new_sub.recv() == b"x"
    # handles from before the close stay dead
    with pytest.raises(o.ChannelClosedError):
        old_pub.publish(b"y")
    with pytest.raises(o.ChannelClosedError):
        old_sub.recv()


def test_sweep_closed(name):
    o.close(name)
    assert o.sweep_closed(3600) == 0
    assert name in o.list_closed()
    time.sleep(0.05)
    assert o.sweep_closed(0.01) >= 1
    assert name not in o.list_closed()
    o.subscriber(name)  # swept == fresh name, attachable again
    with pytest.raises(ValueError):
        o.sweep_closed(-1)


# ── raise_on_publishers_gone ──────────────────────────────────────────────────


def test_gone_raises_after_publishers_leave(name):
    sub = o.subscriber(name, raise_on_publishers_gone=True)
    pub = o.publisher(name)
    pub.publish(b"1")
    pub.detach()
    assert sub.recv() == b"1"  # queued data first
    with pytest.raises(o.PublishersGoneError):
        sub.recv_timeout(500)
    with pytest.raises(TimeoutError):  # edge-triggered: raised once, then waits
        sub.recv_timeout(20)


def test_gone_wakes_blocked_receiver(name):
    sub = o.subscriber(name, raise_on_publishers_gone=True)
    pub = o.publisher(name)
    errs = []

    def rx():
        try:
            sub.recv()
        except o.PublishersGoneError as e:
            errs.append(e)

    t = threading.Thread(target=rx)
    t.start()
    time.sleep(0.05)
    pub.detach()
    t.join(2)
    assert len(errs) == 1


def test_gone_not_raised_when_never_published(name):
    sub = o.subscriber(name, raise_on_publishers_gone=True)
    with pytest.raises(TimeoutError):
        sub.recv_timeout(20)


def test_gone_only_when_last_publisher_leaves(name):
    sub = o.subscriber(name, raise_on_publishers_gone=True)
    a, b = o.publisher(name), o.publisher(name)
    a.detach()
    with pytest.raises(TimeoutError):
        sub.recv_timeout(20)
    b.detach()
    with pytest.raises(o.PublishersGoneError):
        sub.recv_timeout(500)


def test_gone_with_full_buffer_is_not_lost(name):
    sub = o.subscriber(name, capacity=1, raise_on_publishers_gone=True)
    pub = o.publisher(name)
    pub.publish(b"1")
    pub.detach()  # sentinel can't fit
    assert sub.recv() == b"1"
    with pytest.raises(o.PublishersGoneError):
        sub.recv_timeout(500)


def test_default_ignores_publisher_churn(name):
    sub = o.subscriber(name)
    o.publisher(name).detach()
    with pytest.raises(TimeoutError):
        sub.recv_timeout(20)


def test_concurrent_fanout_stress(name):
    n = 5000
    subs = [o.subscriber(name, capacity=n) for _ in range(4)]
    pubs = [o.publisher(name) for _ in range(2)]
    ts = [threading.Thread(target=lambda p=p: [p.publish(b"m") for _ in range(n // 2)]) for p in pubs]
    [t.start() for t in ts]
    [t.join() for t in ts]
    assert [s.queue_depth for s in subs] == [n] * 4


def test_publisher_churn_does_not_fill_buffer_with_wakeups(name):
    # at most ONE wake-up may sit in the queue (so 2 of 3 slots stay usable)
    sub = o.subscriber(name, capacity=3, raise_on_publishers_gone=True)
    for _ in range(10):
        o.publisher(name).detach()
    pub = o.publisher(name)
    assert pub.publish(b"1") == 1 and pub.publish(b"2") == 1
    assert sub.dropped == 0


def test_drain_skips_wakeup_and_keeps_data(name):
    sub = o.subscriber(name, raise_on_publishers_gone=True)
    o.publisher(name).detach()  # queues a wake-up
    o.publisher(name).publish(b"x")
    assert sub.drain() == [b"x"]


def test_sweep_huge_value_is_valueerror():
    with pytest.raises(ValueError):
        o.sweep_closed(1e30)
