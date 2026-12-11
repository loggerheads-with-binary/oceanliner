# Async

The async API uses the same names and semantics as the sync API. It is a
separate core built on `tokio::sync::broadcast`.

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

`pub.publish_sync(b"...")` is a non-awaitable fast path that is safe to call
from sync code.

:::{important}
Sync and async are isolated on purpose, and so are bytes and object channels.
`publisher("x")` does **not** reach `async_subscriber("x")`, and `close("x")`
does not close `async_close("x")`. Each side uses the primitive that suits it
and keeps its own registry.
:::

See {doc}`slow-subscribers` for how async lag differs from sync overflow.
