# Errors

| Exception | Raised when |
|---|---|
| `ChannelClosedError` | Using or attaching to a closed channel (after the backlog is drained) |
| `PublishersGoneError` | `raise_on_publishers_gone=True` and the last publisher detached |
| `SubscriberLagError` | Async only: subscriber fell behind (`.lagged_by`) |
| `TimeoutError` | `recv_timeout` / `publish_wait(timeout_ms=...)` expired |
| `OceanError` | Base class of the three oceanliner errors above |

Signatures and attributes are in the {doc}`api`.
