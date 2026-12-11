# Object channels

`publisher` and `subscriber` carry `bytes`. The `object_*` channels carry **any
Python object**. Nothing is pickled or copied, and every subscriber receives the
very object the publisher passed in (`is` holds).

```python
sub = oceanliner.object_subscriber("jobs")
pub = oceanliner.object_publisher("jobs")

job = {"id": 7, "payload": some_generator}      # no serialisation, so unpicklable things are fine
pub.publish(job)
assert sub.recv() is job
```

|        | Sync | Async |
|--------|------|-------|
| Attach | `object_publisher(name)` · `object_subscriber(name, ..., copier=None)` | `async_object_publisher(name)` · `async_object_subscriber(name, ..., copier=None)` |
| Manage | `object_close` · `object_reopen` · `object_sweep_closed` · `object_list_channels` · `object_list_closed` | the same with an `async_object_` prefix |

Everything else works as it does for bytes: fan-out, `close` / `reopen` /
`sweep_closed`, `raise_on_publishers_gone`, `publish_wait`, lag and `dropped`.

## Behaviour to know

Separate namespace
: `object_publisher("x")` does not reach `subscriber("x")` (bytes) or
  `async_object_subscriber("x")`. Each of the four kinds has its own registry.

Shared by default
: Subscribers share one object, so a mutation by one is visible to the others.
  Give a subscriber its own copy with `copier`.

`None` is a valid object
: The sync `try_recv()` raises `queue.Empty` when nothing is queued, instead of
  returning `None` as the bytes version does.

Thread safety
: Objects are not made thread-safe by this library. Do that yourself if several
  threads touch them. Objects still queued for a subscriber are released when it
  goes away.

## Giving each subscriber its own copy

```python
import copy
sub = oceanliner.object_subscriber("jobs", copier=copy.deepcopy)
```

`copier` is any callable, chosen **per subscriber**. It runs in the receiving
thread (the event-loop thread for async) at delivery, so a slow copier only slows
that subscriber. If it raises, that message is consumed and the error propagates.
