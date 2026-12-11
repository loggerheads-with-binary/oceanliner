# Quick start

## Install

```bash
pip install oceanliner
```

Python 3.10 to 3.14. Prebuilt wheels need no Rust toolchain.

## Publish and subscribe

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

Messages are `bytes`. To send arbitrary Python objects, see
{doc}`guides/objects`.

## Fan-out

Every subscriber receives every message published *after* it attached. Late
subscribers join at the head. There is no replay.

```python
metrics  = oceanliner.subscriber("orders.created")
audit    = oceanliner.subscriber("orders.created")
notifier = oceanliner.subscriber("orders.created")

oceanliner.publisher("orders.created").publish(b"order-data")
assert metrics.recv() == audit.recv() == notifier.recv() == b"order-data"
```

## Receiving

```python
sub.recv()                    # block (GIL released)
sub.recv_timeout(500)         # raises TimeoutError after 500 ms
sub.try_recv()                # bytes, or None
sub.drain()                   # everything queued right now, as a list
```

## Cleaning up

Handles are context managers. Leaving the block only *detaches that handle*.
It never closes the channel for anyone else.

```python
with oceanliner.publisher("jobs.queued") as pub:
    pub.publish(b"job-1")
```

To stop a channel for everyone, see {doc}`guides/closing`.

## Next steps

- Using asyncio? Read {doc}`guides/async`.
- Subscribers falling behind? Read {doc}`guides/slow-subscribers`.
- Browse the {doc}`api`.
