# Closing channels

A channel is open until you close it. With no `close()`, a subscriber simply
waits, whether or not a publisher has ever attached.

```python
oceanliner.close("jobs.queued")      # async twin: async_close
```

After a close:

- Subscribers **drain** what was already queued. Then `recv()` raises
  `ChannelClosedError` and `for msg in sub` stops cleanly.
- A publisher that is already attached raises on `publish()`.
- A new `publisher()` or `subscriber()` on that name raises `ChannelClosedError`.

Closing a name nobody has used leaves a *tombstone*, so it is closed for whoever
shows up later.

## Reopening and sweeping

```python
oceanliner.reopen("jobs.queued")           # True if it was closed; handles from before stay dead
oceanliner.sweep_closed(older_than=3600)   # forget tombstones older than an hour; returns the count
oceanliner.list_closed()                   # names currently closed
oceanliner.list_channels()                 # names currently open
```

:::{tip}
In a long-running server, call `sweep_closed()` from a periodic task so
tombstones do not accumulate. Sweeping a name is equivalent to reopening it.
:::

## When publishers come and go

```python
sub = oceanliner.subscriber("telemetry", raise_on_publishers_gone=True)
```

With the flag on, the subscriber raises `PublishersGoneError` **once**, when the
publisher count drops from above zero to zero. It does so after delivering any
backlog. It never fires if no publisher ever attached, and it waits quietly
afterwards. The default is off, so churn does not break consumers.
