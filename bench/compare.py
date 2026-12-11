"""Compare oceanliner with other ways of moving messages around.

    python -m bench.compare --out benchmarks               # everything (several minutes)
    python -m bench.compare --out /tmp/b --quick           # smoke run
    python -m bench.compare --only sync,pydantic           # subset

Redis is used only when REDIS_URL is set (compose.yaml provides it).
Measures, per system:  publisher-call latency, end-to-end latency (paced),
throughput 1->1 and 1->8 fan-out; async variants; the Pydantic flows.
Writes <out>/results.json; `python -m bench.charts` turns it into PNGs.
"""

from __future__ import annotations

import argparse
import asyncio
import itertools
import json
import os
import platform
import sys
import threading
import time
import traceback
from pathlib import Path

os.environ.setdefault("OCEANLINER_LOG", "off")

from hdrh.histogram import HdrHistogram  # noqa: E402

from bench import adapters as A  # noqa: E402

now = time.perf_counter_ns
PCTS = [50, 90, 99, 99.9, 100]


def hist() -> HdrHistogram:
    return HdrHistogram(1, 60_000_000_000, 3)


def summ(h: HdrHistogram) -> dict:
    d = {f"p{p}": h.get_value_at_percentile(p) for p in PCTS}
    d["n"] = h.get_total_count()
    d["curve"] = [(p, h.get_value_at_percentile(p)) for p in (0, 10, 25, 50, 75, 90, 95, 99, 99.5, 99.9, 99.99, 100)]
    return d


def stamp(size: int) -> bytes:
    return now().to_bytes(8, "little") + b"x" * (size - 8)


def delivered(c) -> int:
    return int(repr(c)[6:-1])  # itertools.count has no peek; repr is "count(N)"


# ── sync metrics ─────────────────────────────────────────────────────────────


def m_call(ad, n):
    """How long does `send()` hold the publisher (1 subscriber draining in the background)?"""
    ad.setup(1, lambda m: None)
    p = b"x" * 64
    for _ in range(min(2000, n)):
        ad.send(p)
    h = hist()
    for _ in range(n):
        t = now()
        ad.send(p)
        h.record_value(max(1, now() - t))
    time.sleep(0.2)
    ad.teardown()
    return summ(h)


def m_e2e(ad, n, gap=0.0005):
    """Latency publish -> subscriber callback, paced so queueing does not dominate."""
    h, cnt, done = hist(), itertools.count(), threading.Event()

    def cb(m):
        h.record_value(max(1, now() - int.from_bytes(m[:8], "little")))
        if next(cnt) == n - 1:
            done.set()

    ad.setup(1, cb)
    for _ in range(n):
        ad.send(stamp(64))
        time.sleep(gap)
    done.wait(5)
    ad.teardown()
    return summ(h)


def m_tp(ad, n, size, n_subs):
    """Send n messages back to back; time until every subscriber has received all of them."""
    total, cnt, done = n * n_subs, itertools.count(), threading.Event()

    def cb(m):
        if next(cnt) == total - 1:
            done.set()

    ad.setup(n_subs, cb)
    p = b"x" * size
    t0 = now()
    for _ in range(n):
        ad.send(p)
    t_sent = now()
    ok = done.wait(30)
    t_done = now()
    got = delivered(cnt)
    ad.teardown()
    el = (t_done - t0) / 1e9
    return {"msgs_per_s": round(n / el), "deliveries_per_s": round(got / el), "send_only_msgs_per_s": round(n / ((t_sent - t0) / 1e9)),
            "delivered_pct": round(100 * got / total, 2), "complete": ok}


def run_sync(quick, redis_url, log):
    R = {}
    for ad in A.sync_adapters(redis_url):
        row = {"group": ad.group, "semantics": ad.semantics}
        k = 10 if quick else 1
        try:
            log(f"sync · {ad.name}: publisher-call")
            row["call"] = m_call(ad, ad.n_calls // k)
            log(f"sync · {ad.name}: e2e latency")
            row["e2e"] = m_e2e(ad, ad.n_latency // (5 if quick else 1))
            if ad.lossy:
                row["note"] = "throughput not measured: publish() skips full subscribers by design"
            else:
                for label, size, subs in (("tp_64B_1", 64, 1), ("tp_4KB_1", 4096, 1), ("tp_64B_8", 64, 8)):
                    log(f"sync · {ad.name}: throughput {label}")
                    row[label] = m_tp(ad, ad.n_throughput // k, size, subs)
        except Exception:  # noqa: BLE001 - one broken system must not sink the run
            row["error"] = traceback.format_exc(limit=3)
            log(f"  !! {ad.name} failed: {row['error'].splitlines()[-1]}")
        R[ad.name] = row
    return R


# ── async metrics ────────────────────────────────────────────────────────────


async def a_e2e(ad, n, gap=0.0005):
    h, cnt, done = hist(), itertools.count(), asyncio.Event()

    def cb(m):
        h.record_value(max(1, now() - int.from_bytes(m[:8], "little")))
        if next(cnt) == n - 1:
            done.set()

    await ad.setup(1, cb)
    for _ in range(n):
        await ad.send(stamp(64))
        await asyncio.sleep(gap)
    try:
        await asyncio.wait_for(done.wait(), 5)
    except asyncio.TimeoutError:
        pass
    await ad.teardown()
    return summ(h)


async def a_tp(ad, n, size, n_subs):
    total, cnt, done = n * n_subs, itertools.count(), asyncio.Event()

    def cb(m):
        if next(cnt) == total - 1:
            done.set()

    await ad.setup(n_subs, cb)
    p = b"x" * size
    t0 = now()
    for i in range(n):
        await ad.send(p)
        if i % 64 == 63:
            await asyncio.sleep(0)  # let consumers run even for systems whose send never yields
    ok = True
    try:
        await asyncio.wait_for(done.wait(), 30)
    except asyncio.TimeoutError:
        ok = False
    el = (now() - t0) / 1e9
    got = delivered(cnt)
    await ad.teardown()
    return {"msgs_per_s": round(n / el), "deliveries_per_s": round(got / el), "delivered_pct": round(100 * got / total, 2), "complete": ok}


async def run_async(quick, redis_url, log):
    R = {}
    for ad in A.async_adapters(redis_url):
        row, k = {"group": ad.group}, (10 if quick else 1)
        try:
            log(f"async · {ad.name}: e2e latency")
            row["e2e"] = await a_e2e(ad, ad.n_latency // (5 if quick else 1))
            for label, size, subs in (("tp_64B_1", 64, 1), ("tp_64B_8", 64, 8)):
                log(f"async · {ad.name}: throughput {label}")
                row[label] = await a_tp(ad, ad.n_throughput // k, size, subs)
        except Exception:  # noqa: BLE001
            row["error"] = traceback.format_exc(limit=3)
            log(f"  !! {ad.name} failed: {row['error'].splitlines()[-1]}")
        R[ad.name] = row
    return R


def env_info():
    return {"python": sys.version.split()[0], "platform": platform.platform(), "machine": platform.machine(),
            "cpu_count": os.cpu_count(), "time": time.strftime("%Y-%m-%d %H:%M:%S"),
            "in_docker": os.path.exists("/.dockerenv"), "redis": bool(os.environ.get("REDIS_URL"))}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="benchmarks")
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--only", default="sync,async,pydantic")
    a = ap.parse_args()
    only = set(a.only.split(","))
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    redis_url = os.environ.get("REDIS_URL")
    log = lambda s: print(s, flush=True)  # noqa: E731
    R = {"env": env_info(), "quick": a.quick}
    if "sync" in only:
        R["sync"] = run_sync(a.quick, redis_url, log)
    if "async" in only:
        R["async"] = asyncio.run(run_async(a.quick, redis_url, log))
    if "pydantic" in only:
        from bench import pydantic_flow

        R["pydantic"] = pydantic_flow.run(a.quick, log)
    (out / "results.json").write_text(json.dumps(R, indent=1))
    log(f"wrote {out / 'results.json'}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
