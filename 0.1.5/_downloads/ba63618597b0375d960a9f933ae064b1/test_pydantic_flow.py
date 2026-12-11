"""Comparative tests: Pydantic -> model_dump_json -> utf-8 -> bytes channel -> model_validate_json
versus the object channel. Same data in, what exactly differs out?"""

import asyncio

import pytest

pydantic = pytest.importorskip("pydantic")
from hypothesis import HealthCheck, given, settings, strategies as st  # noqa: E402
from pydantic import BaseModel, ValidationError  # noqa: E402

import oceanliner as o  # noqa: E402


class Line(BaseModel):
    sku: str
    qty: int
    price: float


class Order(BaseModel):
    id: int
    customer: str
    note: str | None = None
    tags: list[str] = []
    lines: list[Line] = []


def order(n=3, **kw):
    return Order(id=7, customer="ACME 日本語 😀", tags=["a", "b"], lines=[Line(sku=f"S{i}", qty=i + 1, price=i * 1.5) for i in range(n)], **kw)


# the two flows, written exactly as the user would ------------------------------------------


def json_flow(name, model, n_subs=1):
    subs = [o.subscriber(name) for _ in range(n_subs)]
    pub = o.publisher(name)
    pub.publish(model.model_dump_json().encode("utf-8"))
    return [Order.model_validate_json(s.recv()) for s in subs]


def object_flow(name, model, n_subs=1, copier=None):
    subs = [o.object_subscriber(name, copier=copier) for _ in range(n_subs)]
    pub = o.object_publisher(name)
    pub.publish(model)
    return [s.recv() for s in subs]


def copy_flow(name, model, n_subs=1):
    return object_flow(name, model, n_subs, copier=lambda m: m.model_copy(deep=True))


FLOWS = {"json": json_flow, "object": object_flow, "object+copy": copy_flow}


# ── what is the same ─────────────────────────────────────────────────────────


@pytest.mark.parametrize("flow", FLOWS)
@pytest.mark.parametrize("n_lines", [0, 1, 25, 1000])
def test_every_flow_delivers_an_equal_model(name, flow, n_lines):
    m = order(n_lines)
    (got,) = FLOWS[flow](name, m)
    assert got == m and isinstance(got, Order)


@pytest.mark.parametrize("flow", FLOWS)
def test_unicode_and_optional_fields_survive(name, flow):
    m = Order(id=1, customer="Zoë 💥 \u0000 end", note=None, tags=["日本", ""], lines=[])
    (got,) = FLOWS[flow](name, m)
    assert got == m and got.note is None


@pytest.mark.parametrize("flow", FLOWS)
def test_fanout_every_subscriber_gets_an_equal_model(name, flow):
    m = order(5)
    got = FLOWS[flow](name, m, 4)
    assert len(got) == 4 and all(g == m for g in got)


@settings(max_examples=60, deadline=None, suppress_health_check=list(HealthCheck), database=None)
@given(
    st.builds(
        Order,
        id=st.integers(-(2**31), 2**31),
        customer=st.text(max_size=30),
        note=st.none() | st.text(max_size=10),
        tags=st.lists(st.text(max_size=5), max_size=5),
        lines=st.lists(st.builds(Line, sku=st.text(max_size=8), qty=st.integers(-1000, 1000), price=st.floats(allow_nan=False, allow_infinity=False, width=32)), max_size=8),
    )
)
def test_property_all_flows_agree(m):
    for i, flow in enumerate(FLOWS.values()):
        (got,) = flow(f"hyp_{i}_{id(m)}", m)
        assert got == m
        o.sweep_closed(0)
        o.object_sweep_closed(0)


# ── what is different (the decision-relevant part) ───────────────────────────


def test_identity_json_makes_a_new_object_object_flow_shares_it(name):
    m = order()
    (j,) = json_flow(name + "j", m)
    (ob,) = object_flow(name + "o", m)
    assert j is not m and ob is m


def test_fanout_identity_json_gives_distinct_objects_object_gives_one_shared(name):
    m = order()
    j = json_flow(name + "j", m, 3)
    ob = object_flow(name + "o", m, 3)
    cp = copy_flow(name + "c", m, 3)
    assert len({id(x) for x in j}) == 3
    assert {id(x) for x in ob} == {id(m)}
    assert len({id(x) for x in cp}) == 3 and all(x is not m for x in cp)


def test_mutation_after_publish_json_snapshots_object_shares(name):
    m = order(2)
    jsub, jpub = o.subscriber(name + "j"), o.publisher(name + "j")
    osub, opub = o.object_subscriber(name + "o"), o.object_publisher(name + "o")
    csub, cpub = o.object_subscriber(name + "c", copier=lambda x: x.model_copy(deep=True)), o.object_publisher(name + "c")
    jpub.publish(m.model_dump_json().encode())
    opub.publish(m)
    cpub.publish(m)
    m.lines.append(Line(sku="LATE", qty=1, price=1.0))  # the publisher keeps working on its model
    m.customer = "changed"
    assert Order.model_validate_json(jsub.recv()).customer != "changed"  # serialised at publish time: a snapshot
    assert osub.recv().customer == "changed"  # same object: sees everything, even after publish
    got = csub.recv()  # the copier runs at recv time: it isolates subscribers from each other, NOT from a publisher that keeps mutating
    assert got.customer == "changed" and got is not m


def test_copier_runs_when_the_subscriber_receives_not_when_published(name):
    """Documented trade-off: a copier does not snapshot at publish time, it copies at recv."""
    m = order(1)
    sub = o.object_subscriber(name, copier=lambda x: x.model_copy(deep=True))
    o.object_publisher(name).publish(m)
    m.customer = "changed before recv"
    assert sub.recv().customer == "changed before recv"


def test_subscriber_mutation_leaks_to_other_subscribers_without_a_copier(name):
    m = order(1)
    a, b = o.object_subscriber(name), o.object_subscriber(name)
    o.object_publisher(name).publish(m)
    a.recv().tags.append("poisoned")
    assert "poisoned" in b.recv().tags  # shared mutable state: the cost of zero-copy
    m2 = order(1)
    c, d = o.object_subscriber(name + "x", copier=lambda x: x.model_copy(deep=True)), o.object_subscriber(name + "x", copier=lambda x: x.model_copy(deep=True))
    o.object_publisher(name + "x").publish(m2)
    c.recv().tags.append("poisoned")
    assert "poisoned" not in d.recv().tags and "poisoned" not in m2.tags


@pytest.mark.filterwarnings("ignore::UserWarning")
def test_json_flow_validates_on_receive_object_flow_does_not(name):
    bad = Order.model_construct(id="not-an-int", customer=5, lines="nope")  # bypasses validation on purpose
    sub, pub = o.subscriber(name + "j"), o.publisher(name + "j")
    pub.publish(bad.model_dump_json().encode())
    with pytest.raises(ValidationError):
        Order.model_validate_json(sub.recv())  # the wire format is a validation boundary
    (got,) = object_flow(name + "o", bad)
    assert got is bad and got.id == "not-an-int"  # nothing re-checks a model that travels by reference


def test_json_flow_rejects_garbage_bytes_from_any_publisher(name):
    sub, pub = o.subscriber(name), o.publisher(name)
    pub.publish(b'{"id": 1, "customer": 2')  # truncated JSON from some other producer
    with pytest.raises(ValidationError):
        Order.model_validate_json(sub.recv())


def test_object_channel_carries_things_json_cannot(name):
    class WithHandle(BaseModel):
        model_config = {"arbitrary_types_allowed": True}
        fn: object

    m = WithHandle(fn=lambda: 42)
    with pytest.raises(Exception):
        m.model_dump_json()  # a lambda is not serialisable
    sub, pub = o.object_subscriber(name), o.object_publisher(name)
    pub.publish(m)
    assert sub.recv().fn() == 42


def test_json_flow_payload_is_plain_utf8_bytes_readable_by_any_language(name):
    m = order(1)
    sub, pub = o.subscriber(name), o.publisher(name)
    pub.publish(m.model_dump_json().encode("utf-8"))
    raw = sub.recv()
    assert isinstance(raw, bytes) and raw.decode("utf-8").startswith("{") and '"customer"' in raw.decode()


# ── async ────────────────────────────────────────────────────────────────────


@pytest.mark.parametrize("n_lines", [1, 50])
async def test_async_flows_agree_and_object_flow_shares_identity(name, n_lines):
    m = order(n_lines)
    bs, bp = o.async_subscriber(name + "b"), o.async_publisher(name + "b")
    os_, op = o.async_object_subscriber(name + "o"), o.async_object_publisher(name + "o")
    await bp.publish(m.model_dump_json().encode("utf-8"))
    await op.publish(m)
    j = Order.model_validate_json(await asyncio.wait_for(bs.recv(), 2))
    ob = await asyncio.wait_for(os_.recv(), 2)
    assert j == m == ob and j is not m and ob is m
