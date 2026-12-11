"""Pydantic flows: serialise-and-send-bytes vs send-the-object.

  json    : model_dump_json() -> .encode('utf-8') -> bytes channel -> recv -> model_validate_json()
  pickle  : pickle.dumps -> bytes channel -> recv -> pickle.loads            (reference)
  object  : object channel, the model itself, by reference                    (receiver gets the SAME object)
  object+copy : object channel with copier=model_copy(deep=True)              (each subscriber gets its own copy)
  object+shallow : copier=model_copy()                                        (own top-level object, nested lists/models still shared)

Latency is measured from just before serialisation (publisher side) to just
after the receiver has a usable model, so it includes every stage.
"""

from __future__ import annotations

import itertools
import pickle
import threading
import time

from pydantic import BaseModel

import oceanliner as o

now = time.perf_counter_ns


class Line(BaseModel):
    sku: str
    qty: int
    price: float


class Order(BaseModel):
    id: int
    customer: str
    note: str | None
    tags: list[str]
    lines: list[Line]


SIZES = {"small (1 line, ~0.2 KB)": 1, "medium (25 lines, ~1.5 KB)": 25, "large (1000 lines, ~60 KB)": 1000}


def make(n_lines: int, id_: int = 0) -> Order:
    return Order(id=id_, customer="ACME Corporation", note=None, tags=["a", "b", "c"],
                 lines=[Line(sku=f"SKU-{i:05d}", qty=i % 9 + 1, price=i * 1.25) for i in range(n_lines)])


def to_json_bytes(m: Order) -> bytes:
    return m.model_dump_json().encode("utf-8")


def from_json_bytes(b: bytes) -> Order:
    return Order.model_validate_json(b)


def deep_copy(m: Order) -> Order:
    return m.model_copy(deep=True)


def shallow_copy(m: Order) -> Order:
    return m.model_copy()


FLOWS = {  # name -> (encode, decode, channel kind, copier)
    "json": (to_json_bytes, from_json_bytes, "bytes", None),
    "pickle": (pickle.dumps, pickle.loads, "bytes", None),
    "object": (None, None, "object", None),
    "object+shallow": (None, None, "object", shallow_copy),
    "object+copy": (None, None, "object", deep_copy),
}


def _best(fn, number, repeat=5):
    best = float("inf")
    for _ in range(repeat):
        t = now()
        for _ in range(number):
            fn()
        best = min(best, (now() - t) / number)
    return best


def stages(m: Order, number: int) -> dict:
    """Per-stage cost in ns (same thread, no contention)."""
    raw = to_json_bytes(m)
    pk = pickle.dumps(m)
    ch = f"pf_stage_{id(m)}"
    bs, bp = o.subscriber(ch), o.publisher(ch)
    os_, op = o.object_subscriber(ch), o.object_publisher(ch)
    out = {
        "json serialize": _best(lambda: to_json_bytes(m), number),
        "json deserialize+validate": _best(lambda: from_json_bytes(raw), number),
        "pickle serialize": _best(lambda: pickle.dumps(m), number),
        "pickle deserialize": _best(lambda: pickle.loads(pk), number),
        "deep copy (model_copy)": _best(lambda: deep_copy(m), number),
        "shallow copy (model_copy)": _best(lambda: shallow_copy(m), number),
        "bytes channel publish+recv": _best(lambda: (bp.publish(raw), bs.recv()), number * 20),
        "object channel publish+recv": _best(lambda: (op.publish(m), os_.recv()), number * 20),
        "payload bytes": len(raw),
    }
    for h in (bs, bp, os_, op):
        h.detach()
    return out


def _channels(flow, n_subs):
    enc, dec, kind, copier = FLOWS[flow]
    ch = f"pf_{flow}_{time.monotonic_ns()}"
    if kind == "bytes":
        subs = [o.subscriber(ch, 1 << 15) for _ in range(n_subs)]
        pub = o.publisher(ch)
    else:
        subs = [o.object_subscriber(ch, 1 << 15, copier=copier) for _ in range(n_subs)]
        pub = o.object_publisher(ch)
    return ch, subs, pub, enc, dec, kind


def _close(ch, kind):
    (o.close if kind == "bytes" else o.object_close)(ch)
    (o.sweep_closed if kind == "bytes" else o.object_sweep_closed)(0)


def e2e(flow, m_proto, n, gap=0.0005):
    """Paced publisher -> 1 subscriber thread. Returns latency percentiles in ns."""
    from hdrh.histogram import HdrHistogram

    ch, subs, pub, enc, dec, kind = _channels(flow, 1)
    h, t0s, done = HdrHistogram(1, 60_000_000_000, 3), {}, threading.Event()

    def consume():
        for i, raw in enumerate(subs[0]):
            model = dec(raw) if dec else raw
            h.record_value(max(1, now() - t0s[model.id]))
            if i == n - 1:
                done.set()

    t = threading.Thread(target=consume, daemon=True)
    t.start()
    for i in range(n):
        m = m_proto.model_copy(update={"id": i})  # shallow: cheap, and the lines list is shared
        t0s[i] = now()
        pub.publish(enc(m) if enc else m)
        time.sleep(gap)
    done.wait(30)
    _close(ch, kind)
    t.join(5)
    return {f"p{p}": h.get_value_at_percentile(p) for p in (50, 90, 99, 100)}


def throughput(flow, m_proto, n, n_subs):
    """Burst of n publishes; time until every subscriber has a usable model for every message."""
    ch, subs, pub, enc, dec, kind = _channels(flow, n_subs)
    total, cnt, done = n * n_subs, itertools.count(), threading.Event()

    def consume(s):
        for raw in s:
            if dec:
                dec(raw)
            if next(cnt) == total - 1:
                done.set()

    ts = [threading.Thread(target=consume, args=(s,), daemon=True) for s in subs]
    [t.start() for t in ts]
    t0 = now()
    for _ in range(n):
        pub.publish_wait(enc(m_proto) if enc else m_proto)
    done.wait(60)
    el = (now() - t0) / 1e9
    _close(ch, kind)
    [t.join(5) for t in ts]
    return {"msgs_per_s": round(n / el), "deliveries_per_s": round(total / el)}


def run(quick: bool, log) -> dict:
    R = {}
    for label, n_lines in SIZES.items():
        m = make(n_lines)
        k = 20 if quick else 1
        n_lat = max(100, (3000 if n_lines < 100 else 600) // k)
        n_tp = max(200, (30_000 if n_lines == 1 else 5_000 if n_lines == 25 else 300) // k)
        row = {"stages_ns": stages(m, 50 if n_lines >= 1000 else 500)}
        for flow in FLOWS:
            log(f"pydantic · {label} · {flow}")
            row[flow] = {"e2e_ns": e2e(flow, m, n_lat), "tp_1x1": throughput(flow, m, n_tp, 1), "tp_1x8": throughput(flow, m, max(100, n_tp // 4), 8)}
        R[label] = row
    return R
