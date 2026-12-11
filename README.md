# oceanliner

**Named in-process pub/sub · Rust core · Sync + asyncio · Zero network**

[![PyPI](https://img.shields.io/pypi/v/oceanliner?style=flat-square)](https://pypi.org/project/oceanliner/)
![Python](https://img.shields.io/badge/python-3.10%20%7C%203.11%20%7C%203.12%20%7C%203.13%20%7C%203.14-3776AB?style=flat-square)
![Core](https://img.shields.io/badge/core-Rust%20(PyO3)-DEA584?style=flat-square)
![Transport](https://img.shields.io/badge/transport-in--process-2ea44f?style=flat-square)
![License](https://img.shields.io/badge/license-MIT-blue?style=flat-square)

[Docs](https://loggerheads-with-binary.github.io/oceanliner/stable/) ([all versions](https://loggerheads-with-binary.github.io/oceanliner/versions.html)) · [Quick start](#quick-start) · [Async](#async) · [Closing channels](#closing-channels) · [Slow subscribers](#slow-subscribers) · [API](#api-reference) · [Building](#building-from-source)

* * *

**oceanliner** is a process-global registry of named channels. Any part of your
program can publish to `"orders.created"` and any other part can subscribe to it,
with no handles to pass around, no broker, no sockets. It is
[Redis pub/sub](https://redis.io/docs/latest/develop/interact/pubsub/) semantics
at in-memory speed (about 50 ns per `publish`).

```python
import oceanliner

pub = oceanliner.publisher("orders.created")

# ...in a completely different module:
sub = oceanliner.subscriber("orders.created")

pub.publish(b"order-123")
assert sub.recv() == b"order-123"
```

> **Status:** `0.1.0`, available on [PyPI](https://pypi.org/project/oceanliner/). Sync and async APIs are complete.
> Sibling of [ferryboat](https://github.com/loggerheads-with-binary/ferryboat), which gives you point-to-point
> channels by passing `(tx, rx)` handles instead of names.

## Why oceanliner

| You want…                                   | oceanliner gives you…                                         |
|---------------------------------------------|---------------------------------------------------------------|
| Decoupled modules that talk by name         | `publisher("x")` / `subscriber("x")` anywhere in the process  |
| Fan-out                                     | Every subscriber gets its own copy of every message           |
| Publishers that never stall                 | `publish()` never blocks; slow subscribers are *their* problem |
| Lossless delivery when you need it          | `publish_wait()` blocks until everyone has accepted           |
| Services where publishers come and go       | Opt-in `raise_on_publishers_gone`; off by default             |
| A hard stop                                 | `close(name)`: drain, then everyone errors out                |
| Both threads and asyncio                    | Two independent Rust cores, one naming scheme                 |

**Not for you if** you need cross-process delivery, persistence, replay for late
subscribers, or wildcard topics. Use Redis or NATS for those.

## Quick start

```bash
pip install oceanliner
```

```python
import threading
import oceanliner

oceanliner.configure_logging(level="INFO")

def worker():
    sub = oceanliner.subscriber("orders.created")   # attach by name
    for msg in sub:                                 # ends when the channel is closed
        print("processing", msg.decode())

threading.Thread(target=worker, daemon=True).start()

pub = oceanliner.publisher("orders.created")
pub.publish(b'{"id": "order-123"}')
```

Fan-out: every subscriber receives every message published *after* it attached
(late subscribers join at the head; there is no replay).

```python
metrics  = oceanliner.subscriber("orders.created")
audit    = oceanliner.subscriber("orders.created")
notifier = oceanliner.subscriber("orders.created")

oceanliner.publisher("orders.created").publish(b"order-data")
assert metrics.recv() == audit.recv() == notifier.recv() == b"order-data"
```

Receiving, four ways:

```python
sub.recv()                    # block (GIL released)
sub.recv_timeout(500)         # raises TimeoutError after 500 ms
sub.try_recv()                # bytes, or None
sub.drain()                   # everything queued right now, as a list
```

Handles are context managers; leaving the block only *detaches that handle*
and never closes the channel for anyone else:

```python
with oceanliner.publisher("jobs.queued") as pub:
    pub.publish(b"job-1")
```

## Async

Same names, same semantics, a separate core built on `tokio::sync::broadcast`.

```python
import asyncio
import oceanliner

async def producer():
    async with oceanliner.async_publisher("payments.done") as pub:
        for i in range(1000):
            await pub.publish(f"payment-{i}".encode())
    oceanliner.async_close("payments.done")

async def consumer(label: str):
    sub = oceanliner.async_subscriber("payments.done")
    async for msg in sub:                       # ends cleanly on close
        print(label, msg.decode())

async def main():
    await asyncio.gather(producer(), consumer("analytics"), consumer("alerts"))

asyncio.run(main())
```

`pub.publish_sync(b"...")` is a non-awaitable fast path that is safe from sync code.

> **Sync and async are isolated on purpose, and so are bytes and object channels.** `publisher("x")` does **not** reach
> `async_subscriber("x")`, and `close("x")` does not close `async_close("x")`.
> Each side uses the primitive that suits it, and each has its own registry.

## Object channels (any Python object)

`publisher` / `subscriber` carry `bytes`. The `object_*` channels carry **any Python
object**: nothing is pickled or copied, and every subscriber receives the very
object the publisher passed in (`is` holds).

| | Sync | Async |
|---|---|---|
| Attach | `object_publisher(name)` · `object_subscriber(name, ..., copier=None)` | `async_object_publisher(name)` · `async_object_subscriber(name, ..., copier=None)` |
| Manage | `object_close` · `object_reopen` · `object_sweep_closed` · `object_list_channels` · `object_list_closed` | the same with an `async_object_` prefix |

```python
sub = oceanliner.object_subscriber("jobs")
pub = oceanliner.object_publisher("jobs")

job = {"id": 7, "payload": some_generator}      # no serialisation, so unpicklable things are fine
pub.publish(job)
assert sub.recv() is job
```

Everything else works as it does for bytes: fan-out, `close`/`reopen`/`sweep_closed`,
`raise_on_publishers_gone`, `publish_wait`, lag and `dropped`.

- **Separate namespace.** `object_publisher("x")` does not reach `subscriber("x")`
  (bytes) or `async_object_subscriber("x")`. Each of the four kinds has its own registry.
- **Shared by default.** Subscribers share one object, so a mutation by one is visible
  to the others. Give a subscriber its own copy with `copier`:

  ```python
  import copy
  sub = oceanliner.object_subscriber("jobs", copier=copy.deepcopy)
  ```

  `copier` is any callable, chosen **per subscriber**. It runs in the receiving thread
  (the event-loop thread for async) at delivery, so a slow copier only slows that
  subscriber. If it raises, that message is consumed and the error propagates.
- **`None` is a valid object.** So the sync `try_recv()` raises `queue.Empty` when
  nothing is queued, instead of returning `None` as the bytes version does.
- Objects are not made thread-safe by this library; do that yourself if several threads
  touch them. Objects still queued for a subscriber are released when it goes away.

## Closing channels

A channel is open until you close it. With no `close()`, a subscriber simply
waits, whether or not a publisher has ever attached.

```python
oceanliner.close("jobs.queued")      # async twin: async_close
```

After a close:

- subscribers **drain** what was already queued, then `recv()` raises
  `ChannelClosedError` and `for msg in sub` stops cleanly;
- a publisher that is already attached raises on `publish()`;
- a new `publisher()` / `subscriber()` on that name raises `ChannelClosedError`.

Closing a name nobody has used leaves a *tombstone*, so it is closed for whoever
shows up later.

```python
oceanliner.reopen("jobs.queued")           # True if it was closed; handles from before stay dead
oceanliner.sweep_closed(older_than=3600)   # forget tombstones older than an hour; returns the count
oceanliner.list_closed()                   # names currently closed
oceanliner.list_channels()                 # names currently open
```

Long-running server? Call `sweep_closed()` from a periodic task so tombstones
don't accumulate. Sweeping a name is equivalent to reopening it.

### When publishers come and go

```python
sub = oceanliner.subscriber("telemetry", raise_on_publishers_gone=True)
```

With the flag on, the subscriber raises `PublishersGoneError` **once** when the
publisher count drops from above zero to zero, after delivering any backlog. It
never fires if no publisher ever attached, and it waits quietly afterwards. The
default is off, so churn does not break consumers.

## Slow subscribers

The publisher never waits for a subscriber. What happens to the subscriber
differs per side, because the underlying primitives differ:

| | Sync | Async |
|---|---|---|
| Buffer | Per subscriber, `capacity` messages (default 1024) | One ring per name; `capacity` is set by **whoever creates the name first** |
| When it overflows | `publish()` skips that subscriber and logs a WARN | Subscriber's next `recv()` raises `SubscriberLagError` |
| How you see it | `sub.dropped`: running count of skipped messages | `err.lagged_by`; call `sub.resubscribe()` to jump to the head |
| Lossless option | `pub.publish_wait(data, timeout_ms=None)` | n/a |

```python
try:
    msg = await sub.recv()
except oceanliner.SubscriberLagError as e:
    print(f"missed {e.lagged_by}; resyncing")
    sub.resubscribe()
```

## Errors

| Exception | Raised when |
|---|---|
| `ChannelClosedError` | Using or attaching to a closed channel (after the backlog is drained) |
| `PublishersGoneError` | `raise_on_publishers_gone=True` and the last publisher detached |
| `SubscriberLagError` | Async only: subscriber fell behind (`.lagged_by`) |
| `TimeoutError` | `recv_timeout` / `publish_wait(timeout_ms=...)` expired |
| `OceanError` | Base class of the three above |

## Logging

Rust `tracing` events go straight to stderr (no GIL involved).

```python
oceanliner.configure_logging(level="DEBUG", fmt="json")   # fmt: "text" (default) | "json"
```

| Variable                | Default | Effect                                      |
|-------------------------|---------|---------------------------------------------|
| `OCEANLINER_LOG`        | `info`  | Level filter; overrides `configure_logging` |
| `OCEANLINER_LOG_FORMAT` | `text`  | `text` or `json` (fixed by the first init)  |

## API reference

| Sync | Async |
|---|---|
| `publisher(name)` | `async_publisher(name, capacity=1024)` |
| `subscriber(name, capacity=1024, raise_on_publishers_gone=False)` | `async_subscriber(name, capacity=1024, raise_on_publishers_gone=False)` |
| `close(name)` · `reopen(name)` | `async_close(name)` · `async_reopen(name)` |
| `sweep_closed(older_than=0.0)` | `async_sweep_closed(older_than=0.0)` |
| `list_channels()` · `list_closed()` | `async_list_channels()` · `async_list_closed()` |

**Publisher:** `publish(data) -> int` · `publish_wait(data, timeout_ms=None) -> int` (sync) ·
`await publish(data)` / `publish_sync(data)` (async) · `.subscriber_count` · `.name` · `.detach()`

**Subscriber:** `recv()` · `recv_timeout(ms)` · `try_recv()` · `drain()` (sync) ·
`await recv()` · `drain()` · `resubscribe()` (async) · `.queue_depth` · `.dropped` (sync) · `.name` · `.detach()`

Messages are `bytes`. Handles are in-process only and cannot be pickled or sent
to another process.

## Performance

Measured against `queue.SimpleQueue`, pypubsub, blinker, ZeroMQ and Redis (same Docker run;
green = best in each column):

![Benchmark scorecard](benchmarks/charts/00_scorecard.png)

oceanliner is within ~1.5× of a bare queue while adding names, fan-out and close
semantics, and is 100–600× faster than ZeroMQ/Redis for fan-out (inside one process).
For Pydantic models, the object channel beats JSON-bytes by 9× (tiny) to ~870× (1000 lines).
The decision guide, all charts and how to reproduce are in [benchmarks/](https://github.com/loggerheads-with-binary/oceanliner/blob/main/benchmarks/README.md).

## Building from source

Requires Rust ≥ 1.85, Python 3.10–3.14 and [maturin](https://www.maturin.rs) ≥ 1.4.

```bash
python -m venv .venv && source .venv/bin/activate
pip install maturin pytest pytest-asyncio
maturin develop --release
pytest
```

```bash
maturin build --release      # wheel only, into target/wheels/
```

## Design notes

- **Registry:** a process-global `name → slot` map, one instance per side. Handles
  hold an `Arc` to their slot, so `publish` never touches the map; the cost of
  the close feature is one atomic load per publish.
- **Messages** are stored once as `Arc<[u8]>` and shared across subscribers.
- **Names are garbage-collected** when no publisher or subscriber holds them. Closed
  names are kept as tombstones until `reopen` or `sweep_closed`.
- **Blocking calls** (`recv`, `publish_wait`) release the GIL.

## License

MIT, see [LICENSE](https://github.com/loggerheads-with-binary/oceanliner/blob/main/LICENSE).
