# Slow subscribers

The publisher never waits for a subscriber. What happens to the subscriber
differs per side, because the underlying primitives differ.

|                   | Sync | Async |
|-------------------|------|-------|
| Buffer            | Per subscriber, `capacity` messages (default 1024) | One ring per name; `capacity` is set by **whoever creates the name first** |
| When it overflows | `publish()` skips that subscriber and logs a WARN | The subscriber's next `recv()` raises `SubscriberLagError` |
| How you see it    | `sub.dropped`: running count of skipped messages | `err.lagged_by`; call `sub.resubscribe()` to jump to the head |
| Lossless option   | `pub.publish_wait(data, timeout_ms=None)` | n/a |

## Recovering from lag (async)

```python
try:
    msg = await sub.recv()
except oceanliner.SubscriberLagError as e:
    print(f"missed {e.lagged_by}; resyncing")
    sub.resubscribe()
```

## Lossless delivery (sync)

`publish_wait()` blocks until every subscriber has accepted the message, or until
`timeout_ms` expires and `TimeoutError` is raised.

```python
pub.publish_wait(b"must-not-drop", timeout_ms=2000)
```
