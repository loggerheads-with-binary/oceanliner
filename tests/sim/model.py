"""Reference model: the *intended* semantics of oceanliner, as plain Python.

Deliberately naive (lists, no threads, no locks) so it is obviously correct.
The simulator runs every operation on both the real extension and this model
and fails on the first observable difference. Mirrors the shape of the real
API so the executor can call both with the same method names.
"""

from __future__ import annotations


class Err(Exception):
    """Model-side exception; `kind` is the real exception's class name."""

    def __init__(self, kind: str, **extra: object) -> None:
        super().__init__(kind)
        self.kind, self.extra = kind, extra


BLOCK = object()  # the real call would block forever: the executor swaps in a timeout variant


def _check_name(name: str) -> None:
    if name == "":
        raise Err("ValueError")


class Slot:
    def __init__(self, name: str) -> None:
        self.name, self.closed, self.closed_at, self.pubs = name, False, None, 0
        self.subs: list = []  # attached subscribers, fan-out order


class Registry:
    """name -> slot map: GC, tombstones, reopen, sweep. Shared by both sides."""

    def __init__(self) -> None:
        self.now, self.map = 0.0, {}

    def slot(self, name: str) -> Slot:
        return self.map.setdefault(name, self.new_slot(name))

    def gc(self, slot: Slot) -> None:
        if not slot.closed and slot.pubs == 0 and not slot.subs and self.map.get(slot.name) is slot:
            del self.map[slot.name]

    def close(self, name: str) -> None:
        _check_name(name)
        s = self.slot(name)
        if not s.closed:
            s.closed, s.closed_at = True, self.now
            self.on_close(s)

    def reopen(self, name: str) -> bool:
        s = self.map.get(name)
        if s is not None and s.closed:
            del self.map[name]
            return True
        return False

    def sweep_closed(self, older_than: float = 0.0) -> int:
        if older_than < 0:
            raise Err("ValueError")
        dead = [n for n, s in self.map.items() if s.closed and self.now - s.closed_at >= older_than]
        for n in dead:
            del self.map[n]
        return len(dead)

    def list_channels(self) -> list[str]:
        return sorted(n for n, s in self.map.items() if not s.closed)

    def list_closed(self) -> list[str]:
        return sorted(n for n, s in self.map.items() if s.closed)

    def advance(self, seconds: float) -> None:
        self.now += seconds

    def on_close(self, s: Slot) -> None: ...
    def new_slot(self, name: str) -> Slot:
        return Slot(name)


# ── sync ─────────────────────────────────────────────────────────────────────


class SyncModel(Registry):
    def on_close(self, s: Slot) -> None:
        s.subs.clear()  # receivers keep their queue, then see "closed"

    def publisher(self, name: str) -> "SPub":
        _check_name(name)
        s = self.slot(name)
        if s.closed:
            raise Err("ChannelClosedError")
        s.pubs += 1
        return SPub(self, s)

    def subscriber(self, name: str, capacity: int = 1024, raise_on_publishers_gone: bool = False) -> "SSub":
        _check_name(name)
        if capacity == 0:
            raise Err("ValueError")
        s = self.slot(name)
        if s.closed:
            raise Err("ChannelClosedError")
        sub = SSub(self, s, capacity, raise_on_publishers_gone)
        s.subs.append(sub)
        return sub


class SPub:
    def __init__(self, reg: SyncModel, slot: Slot) -> None:
        self.reg, self.slot, self.detached = reg, slot, False

    @property
    def name(self) -> str:
        return self.slot.name

    @property
    def subscriber_count(self) -> int:
        return len(self.slot.subs)

    def _live(self) -> None:
        if self.detached or self.slot.closed:
            raise Err("ChannelClosedError")

    def publish(self, data: bytes) -> int:
        self._live()
        sent = 0
        for sub in self.slot.subs:
            if len(sub.queue) < sub.cap:
                sub.queue.append(data)
                sent += 1
            else:
                sub.dropped += 1
        return sent

    def publish_wait(self, data: bytes, timeout_ms: int | None = None) -> int:
        """Only ever called with a timeout (the executor never lets a plan hang)."""
        self._live()
        sent = 0
        for sub in list(self.slot.subs):
            if len(sub.queue) >= sub.cap:
                raise Err("TimeoutError")  # earlier subscribers keep the message
            sub.queue.append(data)
            sent += 1
        return sent

    def detach(self) -> None:
        if self.detached:
            return
        self.detached = True
        self.slot.pubs -= 1
        if self.slot.pubs == 0 and not self.slot.closed:
            for sub in self.slot.subs:
                sub.flag = True
        self.reg.gc(self.slot)


class SSub:
    def __init__(self, reg: SyncModel, slot: Slot, cap: int, watch: bool) -> None:
        self.reg, self.slot, self.cap, self.watch = reg, slot, cap, watch
        self.queue: list[bytes] = []
        self.dropped, self.flag = 0, False

    @property
    def name(self) -> str:
        return self.slot.name

    @property
    def queue_depth(self) -> int:
        return len(self.queue)

    def _pull(self) -> bytes | None:
        if self.watch and self.flag and not self.queue and self.slot.pubs == 0:
            self.flag = False
            raise Err("PublishersGoneError")
        if self.queue:
            return self.queue.pop(0)
        if self not in self.slot.subs:
            raise Err("ChannelClosedError")
        return None

    def try_recv(self) -> bytes | None:
        return self._pull()

    def recv(self):
        r = self._pull()
        return BLOCK if r is None else r

    def recv_timeout(self, timeout_ms: int) -> bytes:
        r = self._pull()
        if r is None:
            raise Err("TimeoutError")
        return r

    def next(self):
        try:
            r = self._pull()
        except Err as e:
            if e.kind == "ChannelClosedError":
                raise Err("StopIteration") from None
            raise
        return BLOCK if r is None else r

    def drain(self) -> list[bytes]:
        out, self.queue = self.queue, []
        return out

    def detach(self) -> None:
        if self in self.slot.subs:
            self.slot.subs.remove(self)
        self.reg.gc(self.slot)


# ── async ────────────────────────────────────────────────────────────────────


class AsyncModel(Registry):
    """tokio broadcast: one ring per name, per-subscriber read position."""

    def new_slot(self, name: str) -> Slot:
        s = Slot(name)
        s.ring, s.tail, s.msgs = None, 0, {}  # ring is fixed by the first attach
        return s

    def _ensure(self, s: Slot, capacity: int) -> None:
        if s.ring is None:
            s.ring = 1 << (capacity - 1).bit_length()  # tokio rounds capacity up to a power of two

    def publisher(self, name: str, capacity: int = 1024) -> "APub":
        _check_name(name)
        if capacity == 0:
            raise Err("ValueError")
        s = self.slot(name)
        if s.closed:
            raise Err("ChannelClosedError")
        self._ensure(s, capacity)
        s.pubs += 1
        for sub in s.subs:
            sub.pending = True
        return APub(self, s)

    def subscriber(self, name: str, capacity: int = 1024, raise_on_publishers_gone: bool = False) -> "ASub":
        _check_name(name)
        if capacity == 0:
            raise Err("ValueError")
        s = self.slot(name)
        if s.closed:
            raise Err("ChannelClosedError")
        self._ensure(s, capacity)
        sub = ASub(self, s, raise_on_publishers_gone)
        s.subs.append(sub)
        return sub

    def on_close(self, s: Slot) -> None:
        s.ring_closed = True  # receivers stay attached and drain what is buffered


class APub:
    def __init__(self, reg: AsyncModel, slot: Slot) -> None:
        self.reg, self.slot, self.detached = reg, slot, False

    @property
    def name(self) -> str:
        return self.slot.name

    @property
    def subscriber_count(self) -> int:
        return 0 if self.slot.closed else len(self.slot.subs)

    def publish_sync(self, data: bytes) -> int:
        if self.detached or self.slot.closed:
            raise Err("ChannelClosedError")
        s = self.slot
        if not s.subs:
            return 0  # nobody listening: nothing is stored
        s.msgs[s.tail] = data
        s.tail += 1
        return len(s.subs)

    publish = publish_sync

    def detach(self) -> None:
        if self.detached:
            return
        self.detached = True
        self.slot.pubs -= 1
        for sub in self.slot.subs:
            sub.pending = True
        self.reg.gc(self.slot)


class ASub:
    def __init__(self, reg: AsyncModel, slot: Slot, watch: bool) -> None:
        self.reg, self.slot, self.watch = reg, slot, watch
        self.pos, self.pending, self.attached = slot.tail, False, True

    @property
    def name(self) -> str:
        return self.slot.name

    @property
    def queue_depth(self) -> int:
        return self.slot.tail - self.pos if self.attached else 0

    def _oldest(self) -> int:
        return max(0, self.slot.tail - self.slot.ring)

    def recv(self):
        if not self.attached:
            raise Err("ChannelClosedError")
        s = self.slot
        if self.pos < s.tail:
            if self.pos < self._oldest():
                n, self.pos = self._oldest() - self.pos, self._oldest()
                raise Err("SubscriberLagError", lagged_by=n)
            d = s.msgs[self.pos]
            self.pos += 1
            return d
        if s.closed:
            raise Err("ChannelClosedError")
        if self.watch and self.pending:
            self.pending = False
            if s.pubs == 0:
                raise Err("PublishersGoneError")
        return BLOCK

    def next(self):
        try:
            return self.recv()
        except Err as e:
            if e.kind == "ChannelClosedError":
                raise Err("StopAsyncIteration") from None
            raise

    def drain(self) -> list[bytes]:
        if not self.attached:
            return []
        out = []
        self.pos = max(self.pos, self._oldest()) if self.pos < self.slot.tail else self.pos
        while self.pos < self.slot.tail:
            out.append(self.slot.msgs[self.pos])
            self.pos += 1
        return out

    def resubscribe(self) -> None:
        if not self.attached:
            raise Err("ChannelClosedError")
        self.pos = self.slot.tail

    def detach(self) -> None:
        if self.attached:
            self.attached = False
            self.slot.subs.remove(self)
        self.reg.gc(self.slot)
