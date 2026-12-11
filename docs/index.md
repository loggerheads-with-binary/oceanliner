# oceanliner

**Named in-process pub/sub for Python.** Rust core, sync and asyncio APIs, no network.

Any part of your program can publish to `"orders.created"` and any other part can
subscribe to it. There are no handles to pass around, no broker and no sockets.
It has [Redis pub/sub](https://redis.io/docs/latest/develop/interact/pubsub/)
semantics at in-memory speed (about 50 ns per `publish`).

```bash
pip install oceanliner
```

```python
import oceanliner

pub = oceanliner.publisher("orders.created")
# ...in a completely different module:
sub = oceanliner.subscriber("orders.created")

pub.publish(b"order-123")
assert sub.recv() == b"order-123"
```

::::{grid} 1 1 2 3
:gutter: 3

:::{grid-item-card} Quick start
:link: quickstart
:link-type: doc
Install, publish, fan out, and receive four ways.
:::

:::{grid-item-card} Guides
:link: guides/index
:link-type: doc
Async, object channels, closing channels, slow subscribers, logging.
:::

:::{grid-item-card} API reference
:link: api
:link-type: doc
Every class, function and exception.
:::

:::{grid-item-card} Performance
:link: benchmarks
:link-type: doc
Measured against `queue.SimpleQueue`, ZeroMQ, Redis and others.
:::

:::{grid-item-card} Design notes
:link: design
:link-type: doc
How the registry, messages and GIL handling work.
:::

:::{grid-item-card} Source and releases
:link: https://github.com/loggerheads-with-binary/oceanliner
Code, issues and the PyPI package.
:::
::::

## Is it right for you?

| You want… | oceanliner gives you… |
|---|---|
| Decoupled modules that talk by name | `publisher("x")` / `subscriber("x")` anywhere in the process |
| Fan-out | Every subscriber gets its own copy of every message |
| Publishers that never stall | `publish()` never blocks; slow subscribers are *their* problem |
| Lossless delivery when you need it | `publish_wait()` blocks until everyone has accepted |
| Services where publishers come and go | Opt-in `raise_on_publishers_gone`; off by default |
| A hard stop | `close(name)`: drain, then everyone errors out |
| Both threads and asyncio | Two independent Rust cores, one naming scheme |

:::{note}
Not for you if you need cross-process delivery, persistence, replay for late
subscribers, or wildcard topics. Use Redis or NATS for those.
:::

```{toctree}
:hidden:
:caption: Start

quickstart
```

```{toctree}
:hidden:
:caption: Guides

Overview <guides/index>
guides/async
guides/objects
guides/closing
guides/slow-subscribers
guides/logging
```

```{toctree}
:hidden:
:caption: Reference

API reference <api>
errors
```

```{toctree}
:hidden:
:caption: More

Performance <benchmarks>
Raw results <RESULTS>
design
```
