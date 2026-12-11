"""Thin wrappers over the Rust async handles.

Fast paths: ``recv`` returns an already-queued message and ``publish`` sends
immediately, both without the task round-trip (~30 us) that a real wait needs.
``publish`` still yields to the event loop once, so a producer loop cannot
starve its consumers.

Cancellation barrier: cancelling an awaiting ``recv`` (``asyncio.wait_for``, ``asyncio.timeout``,
task cancellation) aborts the Rust task asynchronously. ``settle()`` waits
until it has let go of the receiver, so a ``drain()`` / ``queue_depth`` /
``detach()`` right after a timeout sees the true state.
"""

from __future__ import annotations

import asyncio
from types import TracebackType
from typing import Self

from oceanliner import oceanliner as _ext

__all__ = ["AsyncPublisher", "AsyncSubscriber", "async_publisher", "async_subscriber"]


class AsyncPublisher:
    __slots__ = ("_i",)

    def __init__(self, inner: _ext._AsyncPublisher) -> None:
        self._i = inner

    async def publish(self, data: bytes) -> int:
        """Broadcast; returns how many subscribers it reached. Slow ones get SubscriberLagError."""
        n = self._i.publish_sync(data)
        await asyncio.sleep(0)
        return n

    def publish_sync(self, data: bytes) -> int:
        return self._i.publish_sync(data)

    def detach(self) -> None:
        self._i.detach()

    @property
    def subscriber_count(self) -> int:
        return self._i.subscriber_count

    @property
    def name(self) -> str:
        return self._i.name

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, t: type[BaseException] | None, v: BaseException | None, tb: TracebackType | None) -> bool:
        self._i.detach()
        return False

    def __repr__(self) -> str:
        return repr(self._i)

    def __reduce__(self) -> tuple[object, ...]:
        raise TypeError("AsyncPublisher is an in-process handle: it cannot be pickled or copied")

    __copy__ = __deepcopy__ = lambda self, *a: self.__reduce__()  # noqa: E731


class AsyncSubscriber:
    __slots__ = ("_i",)

    def __init__(self, inner: _ext._AsyncSubscriber) -> None:
        self._i = inner

    async def recv(self) -> bytes:
        r = self._i.try_take()
        if r is not None:
            return r
        try:
            return await self._i.recv()
        except BaseException:  # incl. CancelledError: settle, then propagate
            self._i.settle()
            raise

    def drain(self) -> list[bytes]:
        return self._i.drain()

    def resubscribe(self) -> None:
        self._i.resubscribe()

    def detach(self) -> None:
        self._i.detach()

    @property
    def queue_depth(self) -> int:
        return self._i.queue_depth

    @property
    def name(self) -> str:
        return self._i.name

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> bytes:
        try:
            r = self._i.try_take()
        except _ext.ChannelClosedError:
            raise StopAsyncIteration from None
        if r is not None:
            return r
        try:
            return await self._i.__anext__()
        except BaseException:
            self._i.settle()
            raise

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, t: type[BaseException] | None, v: BaseException | None, tb: TracebackType | None) -> bool:
        self._i.detach()
        return False

    def __repr__(self) -> str:
        return repr(self._i)

    def __reduce__(self) -> tuple[object, ...]:
        raise TypeError("AsyncSubscriber is an in-process handle: it cannot be pickled or copied")

    __copy__ = __deepcopy__ = lambda self, *a: self.__reduce__()  # noqa: E731


def async_subscriber(name: str, capacity: int = 1024, raise_on_publishers_gone: bool = False) -> AsyncSubscriber:
    """Attach an AsyncSubscriber to ``name`` (see the sync ``subscriber`` for semantics)."""
    return AsyncSubscriber(_ext._async_subscriber(name, capacity, raise_on_publishers_gone))


def async_publisher(name: str, capacity: int = 1024) -> AsyncPublisher:
    """Attach an AsyncPublisher to ``name``. ``capacity`` is the ring size, fixed by whoever creates the name first."""
    return AsyncPublisher(_ext._async_publisher(name, capacity))
