"""Exhaustive example-based tests for the sync API: parameter matrices, state x method tables."""

import copy
import itertools
import pickle

import pytest

import oceanliner as o

# ── fan-out matrix: subscribers x capacity x messages ────────────────────────


@pytest.mark.parametrize("n_subs", [0, 1, 2, 5, 17])
@pytest.mark.parametrize("cap", [1, 2, 7])
@pytest.mark.parametrize("msgs", [0, 1, 3, 10])
def test_fanout_matrix(name, n_subs, cap, msgs):
    subs = [o.subscriber(name, cap) for _ in range(n_subs)]
    pub = o.publisher(name)
    got = [pub.publish(f"m{i}".encode()) for i in range(msgs)]
    kept = min(msgs, cap)
    # first `cap` publishes reach every subscriber, later ones are skipped by all of them
    assert got == [n_subs] * kept + [0] * (msgs - kept)
    for s in subs:
        assert s.drain() == [f"m{i}".encode() for i in range(kept)]
        assert s.dropped == msgs - kept
        assert s.queue_depth == 0
    assert pub.subscriber_count == n_subs


@pytest.mark.parametrize("n_subs", [1, 3])
@pytest.mark.parametrize("cap", [1, 4])
def test_publish_wait_matrix_lossless_with_draining_threads(name, n_subs, cap):
    import threading

    subs = [o.subscriber(name, cap) for _ in range(n_subs)]
    pub = o.publisher(name)
    n = 200
    out = [[] for _ in subs]

    def drain(i):
        for _ in range(n):
            out[i].append(subs[i].recv())

    ts = [threading.Thread(target=drain, args=(i,)) for i in range(n_subs)]
    [t.start() for t in ts]
    assert [pub.publish_wait(str(i).encode()) for i in range(n)] == [n_subs] * n
    [t.join(10) for t in ts]
    assert all(o_ == [str(i).encode() for i in range(n)] for o_ in out)
    assert all(s.dropped == 0 for s in subs)


# ── payloads ─────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("size", [0, 1, 2, 255, 4096, 65536, 1 << 20])
def test_payload_sizes_roundtrip(name, size):
    sub, pub = o.subscriber(name), o.publisher(name)
    data = bytes(i % 251 for i in range(size))
    pub.publish(data)
    got = sub.recv()
    assert got == data and type(got) is bytes


def test_all_256_byte_values_roundtrip(name):
    sub, pub = o.subscriber(name), o.publisher(name)
    data = bytes(range(256))
    pub.publish(data)
    assert sub.recv() == data


def test_each_subscriber_gets_an_equal_but_independent_bytes_object(name):
    a, b, pub = o.subscriber(name), o.subscriber(name), o.publisher(name)
    pub.publish(b"x" * 100)
    ra, rb = a.recv(), b.recv()
    assert ra == rb and ra is not rb


@pytest.mark.parametrize("bad", ["text", bytearray(b"a"), memoryview(b"a"), None, 1, [b"a"]], ids=["str", "bytearray", "memoryview", "None", "int", "list"])
@pytest.mark.parametrize("method", ["publish", "publish_wait"])
def test_non_bytes_payload_is_a_typeerror(name, bad, method):
    o.subscriber(name)
    pub = o.publisher(name)
    with pytest.raises(TypeError):
        getattr(pub, method)(bad)


# ── names ────────────────────────────────────────────────────────────────────

GOOD_NAMES = ["a", "a b", "ünï", "日本語", "😀", "x" * 5000, "a.b.c", "a/b", "a\x00b", " ", "orders.created"]


@pytest.mark.parametrize("nm", GOOD_NAMES, ids=lambda s: repr(s)[:20])
def test_any_nonempty_str_is_a_valid_name(nm):
    sub, pub = o.subscriber(nm), o.publisher(nm)
    pub.publish(b"x")
    assert sub.recv() == b"x" and sub.name == pub.name == nm
    assert nm in o.list_channels()


@pytest.mark.parametrize("nm", ["a", "A", "a ", " a", "a.", "ab"])
def test_names_are_exact_match_no_wildcards_no_normalisation(name, nm):
    base = name + "x"
    sub = o.subscriber(base + "a")
    o.publisher(base + nm).publish(b"x")
    assert (sub.try_recv() is not None) == (nm == "a")


@pytest.mark.parametrize("bad", [None, 1, b"x", ["x"], 1.5], ids=repr)
@pytest.mark.parametrize("fn", ["publisher", "subscriber", "close"])
def test_non_str_names_are_typeerrors(bad, fn):
    with pytest.raises(TypeError):
        getattr(o, fn)(bad)


@pytest.mark.parametrize("fn", ["publisher", "subscriber", "close"])
def test_empty_name_is_valueerror(fn):
    with pytest.raises(ValueError):
        getattr(o, fn)("")


def test_lone_surrogate_name_is_rejected():
    with pytest.raises(UnicodeEncodeError):
        o.publisher("\ud800")


# ── capacity / timeout argument validation ───────────────────────────────────


@pytest.mark.parametrize(
    "cap,exc", [(0, ValueError), (-1, OverflowError), (1.5, TypeError), ("3", TypeError), (10**30, OverflowError), (None, TypeError)]
)
def test_bad_capacity(name, cap, exc):
    with pytest.raises(exc):
        o.subscriber(name, cap)


def test_large_capacity_is_fine(name):
    sub, pub = o.subscriber(name, 100_000), o.publisher(name)
    pub.publish(b"x")
    assert sub.recv() == b"x"


@pytest.mark.parametrize("t,exc", [(-1, OverflowError), (2**70, OverflowError), ("1", TypeError), (1.5, TypeError), (None, TypeError)])
def test_bad_recv_timeout(name, t, exc):
    sub = o.subscriber(name)
    with pytest.raises(exc):
        sub.recv_timeout(t)


def test_bad_publish_wait_timeout(name):
    o.subscriber(name)
    pub = o.publisher(name)
    with pytest.raises(OverflowError):
        pub.publish_wait(b"x", -1)
    with pytest.raises(TypeError):
        pub.publish_wait(b"x", "1")


@pytest.mark.parametrize("t", [0, 1, 50])
def test_recv_timeout_returns_available_data_even_with_zero_timeout(name, t):
    sub, pub = o.subscriber(name), o.publisher(name)
    pub.publish(b"x")
    assert sub.recv_timeout(t) == b"x"
    with pytest.raises(TimeoutError):
        sub.recv_timeout(t)


# ── handle state x method tables ─────────────────────────────────────────────


def _pub_state(name, state):
    sub = o.subscriber(name)
    pub = o.publisher(name)
    if state == "detached":
        pub.detach()
    elif state == "closed":
        o.close(name)
    elif state == "reopened":
        o.close(name)
        o.reopen(name)
    return pub, sub


@pytest.mark.parametrize("state,alive", [("fresh", True), ("detached", False), ("closed", False), ("reopened", False)])
@pytest.mark.parametrize("method", ["publish", "publish_wait"])
def test_publisher_state_x_publish(name, state, alive, method):
    pub, _ = _pub_state(name, state)
    if alive:
        assert getattr(pub, method)(b"x") == 1
    else:
        with pytest.raises(o.ChannelClosedError):
            getattr(pub, method)(b"x")


@pytest.mark.parametrize("state", ["fresh", "detached", "closed", "reopened"])
def test_publisher_state_x_inspection_never_raises(name, state):
    pub, _ = _pub_state(name, state)
    assert pub.name == name
    assert isinstance(pub.subscriber_count, int)
    assert name in repr(pub)
    pub.detach()  # idempotent
    pub.detach()
    with pub:  # context manager on a dead handle is fine
        pass


def _sub_state(name, state):
    pub = o.publisher(name)
    sub = o.subscriber(name)
    if state in ("data", "detached_data", "closed_data"):
        pub.publish(b"1")
        pub.publish(b"2")
    if state == "detached_data" or state == "detached_empty":
        sub.detach()
    if state in ("closed_data", "closed_empty"):
        o.close(name)
    return pub, sub


STATES = ["empty", "data", "detached_empty", "detached_data", "closed_empty", "closed_data"]
# (can still pull data?, depth, raises-when-empty)
DEPTH = {"empty": 0, "data": 2, "detached_empty": 0, "detached_data": 2, "closed_empty": 0, "closed_data": 2}
ENDED = {"detached_empty", "detached_data", "closed_empty", "closed_data"}


@pytest.mark.parametrize("state", STATES)
def test_subscriber_state_x_try_recv(name, state):
    _, sub = _sub_state(name, state)
    for expect in ([b"1", b"2"] if DEPTH[state] else []):
        assert sub.try_recv() == expect
    if state in ENDED:
        with pytest.raises(o.ChannelClosedError):
            sub.try_recv()
    else:
        assert sub.try_recv() is None


@pytest.mark.parametrize("state", STATES)
def test_subscriber_state_x_recv_timeout(name, state):
    _, sub = _sub_state(name, state)
    for expect in ([b"1", b"2"] if DEPTH[state] else []):
        assert sub.recv_timeout(10) == expect
    with pytest.raises(o.ChannelClosedError if state in ENDED else TimeoutError):
        sub.recv_timeout(10)


@pytest.mark.parametrize("state", STATES)
def test_subscriber_state_x_recv(name, state):
    _, sub = _sub_state(name, state)
    for expect in ([b"1", b"2"] if DEPTH[state] else []):
        assert sub.recv() == expect
    if state in ENDED:
        with pytest.raises(o.ChannelClosedError):
            sub.recv()


@pytest.mark.parametrize("state", STATES)
def test_subscriber_state_x_iteration(name, state):
    _, sub = _sub_state(name, state)
    if state in ENDED:
        assert list(sub) == ([b"1", b"2"] if DEPTH[state] else [])
        with pytest.raises(StopIteration):
            next(sub)  # stays exhausted
    else:
        assert next(sub) == b"1" if DEPTH[state] else True


@pytest.mark.parametrize("state", STATES)
def test_subscriber_state_x_drain_and_depth(name, state):
    _, sub = _sub_state(name, state)
    assert sub.queue_depth == DEPTH[state]
    assert sub.drain() == ([b"1", b"2"] if DEPTH[state] else [])
    assert sub.drain() == [] and sub.queue_depth == 0


@pytest.mark.parametrize("state", STATES)
def test_subscriber_state_x_inspection_and_detach_are_total(name, state):
    _, sub = _sub_state(name, state)
    assert sub.name == name and sub.dropped == 0
    assert name in repr(sub)
    sub.detach()
    sub.detach()
    with sub:
        pass


# ── registry lifecycle matrix: who keeps a name alive ────────────────────────


@pytest.mark.parametrize("n_pubs", [0, 1, 2])
@pytest.mark.parametrize("n_subs", [0, 1, 2])
@pytest.mark.parametrize("how", ["detach", "del", "ctx"])
def test_name_lives_while_any_handle_lives(name, n_pubs, n_subs, how):
    handles = [o.publisher(name) for _ in range(n_pubs)] + [o.subscriber(name) for _ in range(n_subs)]
    assert (name in o.list_channels()) == bool(handles)
    if how == "del":
        while handles:
            handles.pop()  # last reference: Rust Drop runs now
            assert (name in o.list_channels()) == bool(handles)
    else:
        for h in handles:
            h.detach() if how == "detach" else h.__exit__(None, None, None)
    assert name not in o.list_channels()


def test_publisher_count_is_per_name(name):
    a, b = name + "a", name + "b"
    sa, sb = o.subscriber(a), o.subscriber(b)
    pa = o.publisher(a)
    assert pa.subscriber_count == 1
    o.publisher(b).publish(b"x")
    assert sa.try_recv() is None and sb.try_recv() == b"x"


def test_names_attach_order_does_not_matter(name):
    for order in itertools.permutations(["p", "s1", "s2"]):
        n = f"{name}{''.join(order)}"
        hs = {}
        for h in order:
            hs[h] = o.publisher(n) if h == "p" else o.subscriber(n)
        hs["p"].publish(b"x")
        assert hs["s1"].try_recv() == hs["s2"].try_recv() == b"x"


# ── close / reopen / sweep matrices ──────────────────────────────────────────


@pytest.mark.parametrize("adv", [0, 1, 2, 3])
@pytest.mark.parametrize("older", [0.0, 0.5, 1.5, 2.5])
def test_sweep_age_threshold_matrix(name, adv, older):
    o.close(name)
    o._advance_clock(adv)
    removed = o.sweep_closed(older)
    assert (removed >= 1) == (adv >= older)
    assert (name not in o.list_closed()) == (adv >= older)


@pytest.mark.parametrize("before", ["unknown", "pub", "sub", "both", "closed", "reopened"])
def test_close_from_every_state(name, before):
    hs = []
    if before in ("pub", "both"):
        hs.append(o.publisher(name))
    if before in ("sub", "both"):
        hs.append(o.subscriber(name))
    if before in ("closed", "reopened"):
        o.close(name)
    if before == "reopened":
        o.reopen(name)
    o.close(name)
    assert name in o.list_closed() and name not in o.list_channels()
    with pytest.raises(o.ChannelClosedError):
        o.publisher(name)
    with pytest.raises(o.ChannelClosedError):
        o.subscriber(name)


@pytest.mark.parametrize("closed", [False, True])
def test_reopen_return_value(name, closed):
    if closed:
        o.close(name)
    else:
        o.subscriber(name)  # open and alive
    assert o.reopen(name) is closed
    assert o.reopen(name) is False


def test_reopen_unknown_name_is_false(name):
    assert o.reopen(name) is False


def test_close_does_not_disturb_other_names(name):
    s1, s2 = o.subscriber(name + "1"), o.subscriber(name + "2")
    p1, p2 = o.publisher(name + "1"), o.publisher(name + "2")
    o.close(name + "1")
    assert p2.publish(b"x") == 1 and s2.recv() == b"x"
    with pytest.raises(o.ChannelClosedError):
        p1.publish(b"x")


def test_closed_channel_is_dead_for_good_until_reopen_then_fresh(name):
    old_sub = o.subscriber(name)
    o.close(name)
    o.reopen(name)
    new_pub, new_sub = o.publisher(name), o.subscriber(name)
    new_pub.publish(b"x")
    assert new_sub.recv() == b"x"
    assert old_sub.try_recv.__self__ is old_sub
    with pytest.raises(o.ChannelClosedError):
        old_sub.try_recv()  # old subscriber never sees the new generation


@pytest.mark.parametrize("bad", [-1, -0.001, float("nan"), float("inf"), 1e30, "1", None])
def test_sweep_rejects_bad_ages(bad):
    with pytest.raises((ValueError, TypeError)):
        o.sweep_closed(bad)


@pytest.mark.parametrize("bad", [-1, float("nan"), float("inf")])
def test_advance_clock_rejects_bad_values(bad):
    with pytest.raises(ValueError):
        o._advance_clock(bad)


def test_list_channels_and_closed_are_disjoint_and_sorted_lists(name):
    keep = [o.subscriber(name + c) for c in "zya"]  # noqa: F841
    for c in "dcb":
        o.close(name + c)
    a, b = o.list_channels(), o.list_closed()
    assert isinstance(a, list) and isinstance(b, list)
    assert a == sorted(a) and b == sorted(b)
    assert [n for n in a if n.startswith(name)] == [name + c for c in "ayz"]
    assert [n for n in b if n.startswith(name)] == [name + c for c in "bcd"]
    assert not set(a) & set(b)


# ── raise_on_publishers_gone: history x queue x method ───────────────────────

HISTORY = ["never", "one_left", "two_one_left", "two_both_left", "left_then_back"]


def _history(name, h):
    pubs = {"never": 0, "one_left": 1, "two_one_left": 2, "two_both_left": 2, "left_then_back": 1}[h]
    ps = [o.publisher(name) for _ in range(pubs)]
    return ps


def _apply(h, ps, name):
    if h == "one_left":
        ps[0].detach()
    elif h == "two_one_left":
        ps[0].detach()
    elif h == "two_both_left":
        [p.detach() for p in ps]
    elif h == "left_then_back":
        ps[0].detach()
        return [o.publisher(name)]
    return ps


SHOULD_RAISE = {"never": False, "one_left": True, "two_one_left": False, "two_both_left": True, "left_then_back": False}


@pytest.mark.parametrize("watch", [False, True])
@pytest.mark.parametrize("h", HISTORY)
@pytest.mark.parametrize("queued", [False, True])
@pytest.mark.parametrize("method", ["recv_timeout", "try_recv", "iter"])
def test_publishers_gone_matrix(name, watch, h, queued, method):
    sub = o.subscriber(name, raise_on_publishers_gone=watch)
    ps = _history(name, h)
    if queued and ps:
        ps[0].publish(b"q")
    keep = _apply(h, ps, name)  # noqa: F841 - keeps re-attached publishers alive
    pull = {"recv_timeout": lambda: sub.recv_timeout(5), "try_recv": sub.try_recv, "iter": lambda: next(sub)}[method]
    if queued and ps:
        assert pull() == b"q"  # backlog is always delivered first
    expect_raise = watch and SHOULD_RAISE[h]
    if expect_raise:
        with pytest.raises(o.PublishersGoneError):
            pull()
        # edge-triggered: raised once, the next pull behaves normally (waits)
        if method == "try_recv":
            assert sub.try_recv() is None
        elif method == "recv_timeout":
            with pytest.raises(TimeoutError):
                sub.recv_timeout(5)
    elif method == "try_recv":
        assert sub.try_recv() is None
    elif method == "recv_timeout":
        with pytest.raises(TimeoutError):
            sub.recv_timeout(5)


def test_publishers_gone_not_raised_after_close_just_closed(name):
    sub = o.subscriber(name, raise_on_publishers_gone=True)
    p = o.publisher(name)
    o.close(name)
    p.detach()  # closing is not "publishers gone"
    with pytest.raises(o.ChannelClosedError):
        sub.try_recv()


def test_publishers_gone_is_per_subscriber(name):
    watching, plain = o.subscriber(name, raise_on_publishers_gone=True), o.subscriber(name)
    o.publisher(name).detach()
    with pytest.raises(o.PublishersGoneError):
        watching.try_recv()
    assert plain.try_recv() is None


def test_publishers_gone_never_consumes_or_counts_buffer_space(name):
    sub = o.subscriber(name, capacity=1, raise_on_publishers_gone=True)
    p = o.publisher(name)
    p.detach()
    assert sub.queue_depth == 0
    p2 = o.publisher(name)
    assert p2.publish(b"x") == 1 and sub.dropped == 0


# ── protocol / dunder behaviour ──────────────────────────────────────────────


def test_iter_returns_self_and_enter_returns_self(name):
    sub, pub = o.subscriber(name), o.publisher(name)
    assert iter(sub) is sub
    with sub as s, pub as p:
        assert s is sub and p is pub


def test_context_manager_detaches_and_does_not_swallow_exceptions(name):
    sub = o.subscriber(name)
    with pytest.raises(KeyError):
        with o.publisher(name) as pub:
            raise KeyError("boom")
    assert pub.subscriber_count == 1  # exit detached the publisher, subscriber unaffected
    with pytest.raises(o.ChannelClosedError):
        pub.publish(b"x")
    assert sub.try_recv() is None


@pytest.mark.parametrize("make", [lambda n: o.publisher(n), lambda n: o.subscriber(n)], ids=["pub", "sub"])
@pytest.mark.parametrize("op", [pickle.dumps, copy.copy, copy.deepcopy])
def test_handles_cannot_be_pickled_or_copied(name, make, op):
    with pytest.raises(TypeError):
        op(make(name))


def test_handles_have_no_public_constructor():
    for cls in (o.Publisher, o.Subscriber):
        with pytest.raises(TypeError):
            cls("x")


def test_repr_mentions_name_and_depth(name):
    sub, pub = o.subscriber(name), o.publisher(name)
    pub.publish(b"x")
    assert repr(pub) == f"Publisher(name={name!r})".replace("'", '"') or name in repr(pub)
    assert "queue_depth=1" in repr(sub)


def test_exception_hierarchy():
    assert issubclass(o.ChannelClosedError, o.OceanError)
    assert issubclass(o.PublishersGoneError, o.OceanError)
    assert issubclass(o.SubscriberLagError, o.OceanError)
    assert issubclass(o.OceanError, Exception)
    assert not issubclass(o.ChannelClosedError, TimeoutError)
    assert not issubclass(o.PublishersGoneError, o.ChannelClosedError)  # distinct conditions


def test_error_messages_name_the_channel(name):
    pub = o.publisher(name)
    o.close(name)
    with pytest.raises(o.ChannelClosedError, match=name):
        pub.publish(b"x")
    with pytest.raises(o.ChannelClosedError, match=name):
        o.subscriber(name)


# ── ordering ─────────────────────────────────────────────────────────────────


def test_fifo_order_single_publisher(name):
    sub, pub = o.subscriber(name, 5000), o.publisher(name)
    for i in range(2000):
        pub.publish(i.to_bytes(4, "big"))
    assert [int.from_bytes(m, "big") for m in sub.drain()] == list(range(2000))


def test_interleaved_publishers_keep_global_call_order(name):
    sub = o.subscriber(name, 100)
    a, b = o.publisher(name), o.publisher(name)
    for i in range(20):
        (a if i % 2 else b).publish(bytes([i]))
    assert sub.drain() == [bytes([i]) for i in range(20)]


def test_late_subscriber_sees_only_later_messages_matrix(name):
    pub = o.publisher(name)
    subs = []
    for i in range(5):
        subs.append(o.subscriber(name))
        pub.publish(bytes([i]))
    assert [s.drain() for s in subs] == [[bytes([j]) for j in range(i, 5)] for i in range(5)]


def test_publish_with_no_subscriber_is_dropped_not_buffered(name):
    pub = o.publisher(name)
    assert pub.publish(b"lost") == 0
    sub = o.subscriber(name)
    assert sub.try_recv() is None


def test_dropped_counter_is_per_subscriber_and_never_resets(name):
    small, big = o.subscriber(name, 1), o.subscriber(name, 100)
    pub = o.publisher(name)
    for _ in range(5):
        pub.publish(b"x")
    assert (small.dropped, big.dropped) == (4, 0)
    small.drain()
    pub.publish(b"y")
    assert small.dropped == 4  # space again: delivered
    pub.publish(b"z")
    assert small.dropped == 5


def test_publish_wait_partial_delivery_on_timeout_follows_attach_order(name):
    a, full, c = o.subscriber(name, 5), o.subscriber(name, 1), o.subscriber(name, 5)
    pub = o.publisher(name)
    pub.publish(b"1")
    full_before = full.queue_depth
    with pytest.raises(TimeoutError):
        pub.publish_wait(b"2", timeout_ms=5)
    assert full_before == 1
    assert a.drain() == [b"1", b"2"]  # before the full one: delivered
    assert c.drain() == [b"1"]  # after it: never reached
