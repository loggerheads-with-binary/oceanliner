"""One adapter per system under test, behind the same tiny interface.

Sync adapter:   setup(n_subs, cb) / send(payload) / teardown()
Async adapter:  async setup(n_subs, cb) / async send(payload) / async teardown()

`cb(payload)` is called once per delivery per subscriber. Pull-based systems run
one consumer thread (or task) per subscriber that calls it; callback-based
systems (pypubsub, blinker) call it inline from `send`, as they always do.
Settings are the most favourable *lossless* ones we could find, so rates are
comparable: oceanliner `publish_wait`, ZeroMQ HWM=0, Redis with no
client-output-buffer limit (set in compose.yaml).
"""

from __future__ import annotations

import asyncio
import itertools
import os
import queue
import threading
import time

import oceanliner as o

_uid = itertools.count()


def uid(prefix: str) -> str:
    return f"{prefix}{os.getpid()}_{next(_uid)}"


class Sync:
    lossy = False  # sheds load by design: excluded from throughput (a rate means nothing if messages are skipped)
    name = "?"
    group = "in-process"
    semantics = ""
    n_throughput = 200_000  # messages per throughput run
    n_latency = 5_000
    n_calls = 100_000

    def setup(self, n_subs, cb): ...
    def send(self, payload): ...
    def teardown(self): ...

    def _start_threads(self, n, target):
        self.stop = threading.Event()
        self.threads = [threading.Thread(target=target, args=(i,), daemon=True) for i in range(n)]
        [t.start() for t in self.threads]

    def _join(self):
        self.stop.set()
        [t.join(5) for t in self.threads]


# ── oceanliner ───────────────────────────────────────────────────────────────


class OceanBytes(Sync):
    semantics = "named in-process channels; per-subscriber buffers"

    def __init__(self, lossless=True, obj=False):
        self.lossless, self.obj = lossless, obj
        self.name = "oceanliner object channel" if obj else "oceanliner bytes channel" + ("" if lossless else " · publish() (may skip)")
        self.lossy = not lossless
        self.group = "oceanliner"

    def setup(self, n_subs, cb):
        self.ch = uid("ob")
        sub = o.object_subscriber if self.obj else o.subscriber
        self.subs = [sub(self.ch, 1 << 16) for _ in range(n_subs)]
        self.pub = (o.object_publisher if self.obj else o.publisher)(self.ch)
        self.cb = cb
        self._start_threads(n_subs, self._consume)
        self.send = self.pub.publish_wait if self.lossless else self.pub.publish

    def _consume(self, i):
        cb = self.cb
        for m in self.subs[i]:  # ends when the channel is closed and drained
            cb(m)

    def teardown(self):
        (o.object_close if self.obj else o.close)(self.ch)
        self._join()
        (o.object_sweep_closed if self.obj else o.sweep_closed)(0)


# ── stdlib / python libraries ────────────────────────────────────────────────


class SimpleQueue(Sync):
    name = "queue.SimpleQueue"
    group = "stdlib"
    semantics = "no names or fan-out: one queue per subscriber"

    def setup(self, n_subs, cb):
        self.qs = [queue.SimpleQueue() for _ in range(n_subs)]
        self.cb = cb
        self._start_threads(n_subs, self._consume)

    def _consume(self, i):
        q, cb = self.qs[i], self.cb
        while True:
            m = q.get()
            if m is None:
                return
            cb(m)

    def send(self, payload):
        for q in self.qs:
            q.put(payload)

    def teardown(self):
        [q.put(None) for q in self.qs]
        self._join()


class PyPubSub(Sync):
    name = "pypubsub"
    group = "python lib"
    semantics = "named topics; listeners run inline in the publisher's thread"
    n_throughput = 100_000

    def setup(self, n_subs, cb):
        from pubsub import pub

        self.pub, self.topic = pub, uid("t")
        self.listeners = []
        for _ in range(n_subs):
            def listener(msg, _cb=cb):
                _cb(msg)

            self.listeners.append(listener)  # pypubsub holds weak references
            pub.subscribe(listener, self.topic)

    def send(self, payload):
        self.pub.sendMessage(self.topic, msg=payload)

    def teardown(self):
        self.pub.unsubAll(self.topic)


class Blinker(Sync):
    name = "blinker"
    group = "python lib"
    semantics = "signals; receivers run inline in the sender's thread"
    n_throughput = 200_000

    def setup(self, n_subs, cb):
        from blinker import Signal

        self.sig = Signal()
        self.recv = [lambda sender, _cb=cb: _cb(sender) for _ in range(n_subs)]
        for r in self.recv:
            self.sig.connect(r, weak=False)

    def send(self, payload):
        self.sig.send(payload)

    def teardown(self):
        self.sig = None


# ── message brokers / sockets ────────────────────────────────────────────────


class Zmq(Sync):
    group = "zeromq"
    n_throughput = 100_000
    n_latency = 5_000

    def __init__(self, transport="inproc"):
        self.transport = transport
        self.name = f"ZeroMQ PUB/SUB ({transport})"
        self.semantics = {"inproc": "sockets inside one process", "tcp": "loopback TCP, a broker-less network"}[transport]

    def setup(self, n_subs, cb):
        import zmq

        self.zmq, self.cb = zmq, cb
        self.ctx = zmq.Context()
        self.pubsock = self.ctx.socket(zmq.PUB)
        self.pubsock.setsockopt(zmq.SNDHWM, 0)
        if self.transport == "inproc":
            self.addr = f"inproc://{uid('z')}"
            self.pubsock.bind(self.addr)
        else:
            port = self.pubsock.bind_to_random_port("tcp://127.0.0.1")
            self.addr = f"tcp://127.0.0.1:{port}"
        self.ready = threading.Semaphore(0)
        self._start_threads(n_subs, self._consume)
        for _ in range(n_subs):
            self.ready.acquire()
        time.sleep(0.3)  # ZeroMQ "slow joiner": subscriptions need a moment to propagate

    def _consume(self, i):
        zmq = self.zmq
        s = self.ctx.socket(zmq.SUB)  # sockets are not thread-safe: create in the consumer thread
        s.setsockopt(zmq.RCVHWM, 0)
        s.setsockopt(zmq.SUBSCRIBE, b"")
        s.connect(self.addr)
        self.ready.release()
        cb = self.cb
        while not self.stop.is_set():
            if s.poll(50):
                while True:
                    try:
                        cb(s.recv(zmq.NOBLOCK))
                    except zmq.Again:
                        break
        s.close(0)

    def send(self, payload):
        self.pubsock.send(payload)

    def teardown(self):
        time.sleep(0.1)
        self._join()
        self.pubsock.close(0)
        self.ctx.term()


class Redis(Sync):
    name = "Redis pub/sub (TCP)"
    group = "redis"
    semantics = "external broker over TCP, in another container"
    n_throughput = 20_000
    n_latency = 2_000
    n_calls = 5_000

    def __init__(self, url):
        self.url = url

    def setup(self, n_subs, cb):
        import redis

        self.r = redis.Redis.from_url(self.url)
        self.r.ping()
        self.ch, self.cb = uid("r"), cb
        self.ready = threading.Semaphore(0)
        self._start_threads(n_subs, self._consume)
        for _ in range(n_subs):
            self.ready.acquire()

    def _consume(self, i):
        ps = self.r.pubsub(ignore_subscribe_messages=True)
        ps.subscribe(self.ch)
        ps.get_message(timeout=1)  # subscription confirmation
        self.ready.release()
        cb = self.cb
        while not self.stop.is_set():
            m = ps.get_message(timeout=0.05)
            if m is not None:
                cb(m["data"])
        ps.close()

    def send(self, payload):
        self.r.publish(self.ch, payload)

    def teardown(self):
        time.sleep(0.1)
        self._join()
        self.r.close()


def sync_adapters(redis_url: str | None) -> list[Sync]:
    out = [OceanBytes(lossless=False), OceanBytes(lossless=True), OceanBytes(lossless=True, obj=True), SimpleQueue()]
    for cls in (PyPubSub, Blinker):
        out.append(cls())
    out += [Zmq("inproc"), Zmq("tcp")]
    if redis_url:
        out.append(Redis(redis_url))
    return out


# ── async ────────────────────────────────────────────────────────────────────


class Async:
    name = "?"
    group = "in-process"
    n_throughput = 100_000
    n_latency = 5_000

    async def setup(self, n_subs, cb): ...
    async def send(self, payload): ...
    async def teardown(self): ...


class AOcean(Async):
    group = "oceanliner"

    def __init__(self, obj=False):
        self.obj = obj
        self.name = f"oceanliner async {'object' if obj else 'bytes'}"

    async def setup(self, n_subs, cb):
        self.ch = uid("oa")
        sub = o.async_object_subscriber if self.obj else o.async_subscriber
        self.subs = [sub(self.ch, 1 << 16) for _ in range(n_subs)]
        self.pub = (o.async_object_publisher if self.obj else o.async_publisher)(self.ch, 1 << 16)
        self.tasks = [asyncio.ensure_future(self._consume(s, cb)) for s in self.subs]
        await asyncio.sleep(0)

    @staticmethod
    async def _consume(s, cb):
        async for m in s:
            cb(m)

    async def send(self, payload):
        await self.pub.publish(payload)

    async def teardown(self):
        (o.async_object_close if self.obj else o.async_close)(self.ch)
        await asyncio.gather(*self.tasks)
        (o.async_object_sweep_closed if self.obj else o.async_sweep_closed)(0)


class AQueue(Async):
    name = "asyncio.Queue"
    group = "stdlib"

    async def setup(self, n_subs, cb):
        self.qs = [asyncio.Queue() for _ in range(n_subs)]
        self.tasks = [asyncio.ensure_future(self._consume(q, cb)) for q in self.qs]

    @staticmethod
    async def _consume(q, cb):
        while True:
            m = await q.get()
            if m is None:
                return
            cb(m)

    async def send(self, payload):
        for q in self.qs:
            q.put_nowait(payload)

    async def teardown(self):
        [q.put_nowait(None) for q in self.qs]
        await asyncio.gather(*self.tasks)


class AZmq(Async):
    name = "ZeroMQ asyncio (inproc)"
    group = "zeromq"
    n_throughput = 50_000

    async def setup(self, n_subs, cb):
        import zmq
        import zmq.asyncio

        self.zmq = zmq
        self.ctx = zmq.asyncio.Context()
        self.pubsock = self.ctx.socket(zmq.PUB)
        self.pubsock.setsockopt(zmq.SNDHWM, 0)
        addr = f"inproc://{uid('za')}"
        self.pubsock.bind(addr)
        self.socks = []
        for _ in range(n_subs):
            s = self.ctx.socket(zmq.SUB)
            s.setsockopt(zmq.RCVHWM, 0)
            s.setsockopt(zmq.SUBSCRIBE, b"")
            s.connect(addr)
            self.socks.append(s)
        await asyncio.sleep(0.3)
        self.tasks = [asyncio.ensure_future(self._consume(s, cb)) for s in self.socks]

    @staticmethod
    async def _consume(s, cb):
        import zmq

        try:
            while True:
                cb(await s.recv())
        except (asyncio.CancelledError, zmq.ZMQError):
            return

    async def send(self, payload):
        await self.pubsock.send(payload)

    async def teardown(self):
        await asyncio.sleep(0.1)
        [t.cancel() for t in self.tasks]
        await asyncio.gather(*self.tasks, return_exceptions=True)
        [s.close(0) for s in self.socks]
        self.pubsock.close(0)
        self.ctx.term()


class ARedis(Async):
    name = "Redis pub/sub (asyncio, TCP)"
    group = "redis"
    n_throughput = 20_000
    n_latency = 2_000

    def __init__(self, url):
        self.url = url

    async def setup(self, n_subs, cb):
        import redis.asyncio as aredis

        self.r = aredis.Redis.from_url(self.url)
        self.ch = uid("ra")
        self.pss = []
        for _ in range(n_subs):
            ps = self.r.pubsub(ignore_subscribe_messages=True)
            await ps.subscribe(self.ch)
            self.pss.append(ps)
        self.tasks = [asyncio.ensure_future(self._consume(ps, cb)) for ps in self.pss]

    @staticmethod
    async def _consume(ps, cb):
        try:
            while True:
                m = await ps.get_message(timeout=1.0)
                if m is not None:
                    cb(m["data"])
        except asyncio.CancelledError:
            return

    async def send(self, payload):
        await self.r.publish(self.ch, payload)

    async def teardown(self):
        await asyncio.sleep(0.1)
        [t.cancel() for t in self.tasks]
        await asyncio.gather(*self.tasks, return_exceptions=True)
        for ps in self.pss:
            await ps.aclose()
        await self.r.aclose()


def async_adapters(redis_url: str | None) -> list[Async]:
    out = [AOcean(False), AOcean(True), AQueue(), AZmq()]
    if redis_url:
        out.append(ARedis(redis_url))
    return out
