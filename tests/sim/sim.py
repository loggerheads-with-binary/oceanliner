"""Deterministic simulator (in the spirit of Turso's simulator / TigerBeetle VOPR).

A *plan* is a plain list of ops (JSON-serialisable). `gen_plan(seed)` makes
one from a seed; `run_plan` executes it against the real extension and the
reference model in lockstep and compares every result, error type and
observable counter after every step. Same seed => same plan => same run.

Handles are picked by index into the live handle list (not by id), so a plan
stays valid when ops are removed: that is what makes `shrink` possible.
Time is simulated via `oceanliner._advance_clock`. Blocking calls are never
issued unbounded: when the model says a call would block, the executor runs
the bounded variant and expects a timeout.

    python -m tests.sim run  sync 0 500        # seeds 0..499
    python -m tests.sim replay tests/sim/bugs/sync-17.json
"""

from __future__ import annotations

import asyncio
import itertools
import json
import os
import random
import sys
import threading
from pathlib import Path

os.environ.setdefault("OCEANLINER_LOG", "off")  # before the extension loads

import oceanliner as o  # noqa: E402
from tests.sim.model import BLOCK, AsyncModel, Err, SyncModel

BUGS = Path(__file__).parent / "bugs"
NAMES, CAPS = 3, (1, 2, 3, 5, 8)
_run = itertools.count()


class SimFailure(AssertionError):
    pass


# ── plan generation ──────────────────────────────────────────────────────────

SYNC_OPS = {  # op: weight
    "pub": 6, "sub": 8, "publish": 30, "wait": 3, "recv": 8, "rto": 4, "try": 6, "next": 3,
    "drain": 4, "detach": 3, "drop": 3, "detachp": 5, "dropp": 3, "close": 1, "reopen": 3, "sweep": 3, "adv": 2, "bad": 1,
}
ASYNC_OPS = {k: v for k, v in SYNC_OPS.items() if k not in ("wait", "try", "rto")} | {"resub": 3, "pubsync": 15}


def gen_plan(kind: str, seed: int, steps: int = 120) -> list[list]:
    rng = random.Random(seed)
    table = SYNC_OPS if kind == "sync" else ASYNC_OPS
    ops, weights = list(table), list(table.values())
    plan = []
    for _ in range(steps):
        op = rng.choices(ops, weights)[0]
        plan.append([op, rng.randrange(1000), rng.randrange(1000), rng.randrange(1000)])
    return plan


# ── execution ────────────────────────────────────────────────────────────────


def _norm_real(fn):
    """Run a real call; return ('ok', value) or ('err', ClassName[, extra])."""
    try:
        return ("ok", fn())
    except StopIteration:
        return ("err", "StopIteration")
    except Exception as e:  # noqa: BLE001 - we compare error *types*
        extra = getattr(e, "lagged_by", None)
        return ("err", type(e).__name__) + ((extra,) if extra is not None else ())


def _hang_guard(fn, secs: float = 0.5):
    """Run a possibly-blocking real call in a thread; a hang becomes a reportable result."""
    box: list = []
    t = threading.Thread(target=lambda: box.append(_norm_real(fn)), daemon=True)
    t.start()
    t.join(secs)
    return box[0] if box else ("err", "HANG")


async def _norm_real_async(coro_fn):
    try:
        return ("ok", await coro_fn())
    except StopAsyncIteration:
        return ("err", "StopAsyncIteration")
    except asyncio.TimeoutError:
        return ("err", "TimeoutError")
    except Exception as e:  # noqa: BLE001
        extra = getattr(e, "lagged_by", None)
        return ("err", type(e).__name__) + ((extra,) if extra is not None else ())


def _norm_model(fn):
    try:
        return ("ok", fn())
    except Err as e:
        return ("err", e.kind) + ((e.extra["lagged_by"],) if "lagged_by" in e.extra else ())


class Runner:
    def __init__(self, kind: str) -> None:
        self.kind = kind
        self.is_async = kind == "async"
        self.model = AsyncModel() if self.is_async else SyncModel()
        self.pfx = f"sim{next(_run)}_{kind}_"
        self.names = [f"{self.pfx}{i}" for i in range(NAMES)]
        self.pubs: list = []  # (real, model)
        self.subs: list = []
        self.clock = 0.0
        self.trace: list[str] = []
        self.log: list[str] = []  # every compared result, run-independent: for determinism checks
        self.api = {
            "publisher": o.async_publisher if self.is_async else o.publisher,
            "subscriber": o.async_subscriber if self.is_async else o.subscriber,
            "close": o.async_close if self.is_async else o.close,
            "reopen": o.async_reopen if self.is_async else o.reopen,
            "sweep": o.async_sweep_closed if self.is_async else o.sweep_closed,
            "list": o.async_list_channels if self.is_async else o.list_channels,
            "list_closed": o.async_list_closed if self.is_async else o.list_closed,
        }

    def mine(self, names: list[str]) -> list[str]:
        return sorted(n for n in names if n.startswith(self.pfx))

    # compare real vs model for one op ---------------------------------------
    def both(self, real_fn, model_fn, what: str):
        r = real_fn()
        m = _norm_model(model_fn)
        self.compare(r, m, what)
        return r

    def compare(self, r, m, what: str) -> None:
        self.log.append(repr((what, r)).replace(self.pfx, "P_"))
        if r != m:
            raise SimFailure(f"{what}: real={r!r} model={m!r}")

    async def step(self, op: list) -> None:
        name, a, b, c = op
        nm = self.names[a % NAMES]
        data = b"" if b % 7 == 0 else f"m{b % 40}".encode()
        cap, watch = CAPS[b % len(CAPS)], (c % 4 != 0)  # 75% watch publishers-gone
        api, M = self.api, self.model
        self.trace.append(f"{name} {a} {b} {c}")

        if name == "pub":
            await self._create("publisher", nm, self.pubs, f"publisher({nm})", nm)
        elif name == "sub":
            await self._create("subscriber", nm, self.subs, f"subscriber({nm},{cap},{watch})", nm, cap, watch)
        elif name in ("publish", "pubsync", "wait"):
            await self._pub_op(name, a, data)
        elif name in ("recv", "rto", "try", "next", "drain", "resub", "detach", "drop", "detachp", "dropp"):
            await self._sub_or_pub_op(name, a)
        elif name == "close":
            self.compare(*self._reg("close", nm), f"close({nm})")
        elif name == "reopen":
            self.compare(*self._reg("reopen", nm), f"reopen({nm})")
        elif name == "sweep":
            older = (0.0, 0.5, 1.5, 2.5)[a % 4]
            self.compare(*self._reg("sweep", older), f"sweep({older})")
        elif name == "adv":
            secs = 1 + a % 2
            o._advance_clock(secs)
            M.advance(secs)
        elif name == "bad":
            bad = [("publisher", ""), ("subscriber", ""), ("sweep", -1.0), ("close", "")][a % 4]
            r = _norm_real(lambda: api[bad[0]](bad[1]))
            m = _norm_model(lambda: getattr(M, {"sweep": "sweep_closed"}.get(bad[0], bad[0]))(bad[1]))
            self.compare(r, m, f"bad {bad}")
        self.invariants()

    def _reg(self, what: str, arg):
        mname = {"sweep": "sweep_closed"}.get(what, what)
        return _norm_real(lambda: self.api[what](arg)), _norm_model(lambda: getattr(self.model, mname)(arg))

    async def _create(self, factory: str, nm, bucket, what, *args) -> None:
        # model first: if it raises, nothing is appended on either side
        m = _norm_model(lambda: getattr(self.model, factory)(*args))
        r = _norm_real(lambda: self.api[factory](*args))
        self.compare(r[:2] if r[0] == "err" else ("ok", None), m if m[0] == "err" else ("ok", None), what)
        if r[0] == "ok":
            bucket.append((r[1], m[1]))

    async def _pub_op(self, name: str, a: int, data: bytes) -> None:
        if not self.pubs:
            return
        real, model = self.pubs[a % len(self.pubs)]
        if name == "publish":
            meth = "publish_sync" if self.is_async and a % 2 else "publish"
            if self.is_async and meth == "publish":
                r = await _norm_real_async(lambda: real.publish(data))
            else:
                r = _norm_real(lambda: getattr(real, meth)(data))
            m = _norm_model(lambda: model.publish(data))
        elif name == "pubsync":
            r = _norm_real(lambda: real.publish_sync(data))
            m = _norm_model(lambda: model.publish_sync(data))
        else:  # wait (sync only): bounded so a full subscriber times out
            r = _norm_real(lambda: real.publish_wait(data, timeout_ms=1))
            m = _norm_model(lambda: model.publish_wait(data, timeout_ms=1))
        self.compare(r, m, f"{name} {data!r} on {model.name}")

    async def _sub_or_pub_op(self, name: str, a: int) -> None:
        if name in ("detachp", "dropp"):
            name = name[:-1]
            bucket, extra = self.pubs, "pub"
        else:
            bucket, extra = self.subs, "sub"
        if not bucket:
            return
        i = a % len(bucket)
        real, model = bucket[i]
        if name in ("detach", "drop"):
            self.compare(_norm_real(real.detach), _norm_model(model.detach), f"detach {extra}")
            if name == "drop":
                del bucket[i]
                del real  # refcount -> Rust Drop runs here
            return
        if extra != "sub":
            return
        what = f"{name} on {model.name}"
        if name == "drain":
            self.compare(_norm_real(real.drain), _norm_model(model.drain), what)
        elif name == "resub":
            self.compare(_norm_real(real.resubscribe), _norm_model(model.resubscribe), what)
        else:
            await self._receive(name, real, model, what)

    async def _receive(self, name: str, real, model, what: str) -> None:
        m = _norm_model(model.next if name == "next" else model.recv if name != "try" and name != "rto" else
                        (model.try_recv if name == "try" else lambda: model.recv_timeout(1)))
        if m == ("ok", BLOCK):
            m = ("err", "TimeoutError")  # model says it would wait: run the bounded variant
            call = "bounded"
        else:
            call = name
        if self.is_async:
            if call == "bounded":
                r = await _norm_real_async(lambda: asyncio.wait_for(real.recv(), 0.02))
            elif name == "next":
                r = await _norm_real_async(lambda: asyncio.wait_for(real.__anext__(), 2))
            else:
                r = await _norm_real_async(lambda: asyncio.wait_for(real.recv(), 2))
        else:
            fn = {
                "recv": real.recv, "next": lambda: next(real), "try": real.try_recv,
                "rto": lambda: real.recv_timeout(1), "bounded": lambda: real.recv_timeout(1),
            }[call]
            r = _hang_guard(fn) if call in ("recv", "next") else _norm_real(fn)
        self.compare(r, m, what)

    def invariants(self) -> None:
        M, api = self.model, self.api
        self.compare(("ok", self.mine(api["list"]())), ("ok", self.mine(M.list_channels())), "list_channels")
        self.compare(("ok", self.mine(api["list_closed"]())), ("ok", self.mine(M.list_closed())), "list_closed")
        for real, model in self.subs:
            self.compare(("ok", (real.queue_depth, real.name)), ("ok", (model.queue_depth, model.name)), f"sub state {model.name}")
            if not self.is_async:
                self.compare(("ok", real.dropped), ("ok", model.dropped), f"dropped {model.name}")
        for real, model in self.pubs:
            self.compare(("ok", real.subscriber_count), ("ok", model.subscriber_count), f"subscriber_count {model.name}")

    def cleanup(self) -> None:
        self.pubs.clear()
        self.subs.clear()
        (o.async_sweep_closed if self.is_async else o.sweep_closed)(0)


async def _run_async(kind: str, plan: list[list]) -> list[str]:
    r = Runner(kind)
    try:
        for i, op in enumerate(plan):
            try:
                await r.step(op)
            except SimFailure as e:
                raise SimFailure(f"step {i} {op}: {e}") from None
        return r.log
    finally:
        r.cleanup()


def run_plan(kind: str, plan: list[list]) -> list[str]:
    """Run `plan` against real + model. Returns the compared-result log; raises SimFailure."""
    return asyncio.run(_run_async(kind, plan))


def fails(kind: str, plan: list[list]) -> bool:
    try:
        run_plan(kind, plan)
        return False
    except SimFailure:
        return True


def shrink(kind: str, plan: list[list]) -> list[list]:
    """Greedy delta-debugging: drop chunks of ops while the plan still fails."""
    n = len(plan) // 2
    while n >= 1:
        i = 0
        while i < len(plan):
            cand = plan[:i] + plan[i + n:]
            if cand and fails(kind, cand):
                plan = cand
            else:
                i += n
        n //= 2
    return plan


def check_seed(kind: str, seed: int, steps: int = 120) -> None:
    """Run one seed; on failure shrink, save to the bug base, and re-raise with a replay hint."""
    plan = gen_plan(kind, seed, steps)
    try:
        run_plan(kind, plan)
    except SimFailure as e:
        small = shrink(kind, plan)
        BUGS.mkdir(exist_ok=True)
        path = BUGS / f"{kind}-seed{seed}.json"
        path.write_text(json.dumps(small))
        try:
            run_plan(kind, small)
        except SimFailure as e2:
            raise SimFailure(
                f"{kind} seed={seed} (original: {e})\nshrunk to {len(small)} ops -> {path}\n{e2}\n"
                f"replay: python -m tests.sim replay {path}"
            ) from None
        raise


def main(argv: list[str]) -> int:
    if argv[:1] == ["replay"]:
        path = Path(argv[1])
        kind = path.name.split("-")[0]
        run_plan(kind, json.loads(path.read_text()))
        print("ok")
        return 0
    if argv[:1] == ["run"]:
        kind, lo, hi = argv[1], int(argv[2]), int(argv[3])
        bad = 0
        for seed in range(lo, hi):
            try:
                check_seed(kind, seed)
            except SimFailure as e:
                bad += 1
                print(f"FAIL {e}\n")
        print(f"{hi - lo} seeds, {bad} failed")
        return 1 if bad else 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
