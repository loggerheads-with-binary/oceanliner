"""Latency + throughput benchmarks -> bench/results/latest.json and bench/report.html.

    python -m bench.run                      # full run (~1-2 min)
    python -m bench.run --quick              # smoke run (~10 s)
    python -m bench.run --baseline bench/results/main.json --max-regress 20

Latencies are recorded per call into HdrHistograms (ns), so tails (p99.9, max)
are real, not averages. `timer floor` is the cost of the clock itself.
Baselines: queue.SimpleQueue (sync) and asyncio.Queue (async).
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import queue
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

os.environ.setdefault("OCEANLINER_LOG", "off")

from hdrh.histogram import HdrHistogram  # noqa: E402

import oceanliner as o  # noqa: E402

OUT = Path(__file__).parent
PCTS = [50, 90, 99, 99.9, 99.99, 100]
now = time.perf_counter_ns


def hist() -> HdrHistogram:
    return HdrHistogram(1, 60_000_000_000, 3)


def summarize(h: HdrHistogram) -> dict:
    d = {f"p{p}": h.get_value_at_percentile(p) for p in PCTS}
    d["mean"] = round(h.get_mean_value(), 1)
    d["n"] = h.get_total_count()
    # percentile curve for the chart: (percentile, ns), log-spaced towards 100
    d["curve"] = [(p, h.get_value_at_percentile(p)) for p in [0, 10, 25, 50, 75, 90, 95, 99, 99.5, 99.9, 99.95, 99.99, 99.999, 100]]
    return d


# ── A. per-call publish latency ──────────────────────────────────────────────


def timer_floor(n: int) -> dict:
    h = hist()
    for _ in range(n):
        t = now()
        h.record_value(max(1, now() - t))
    return summarize(h)


def publish_latency(n: int, subs_n: int, kind: str, payload: int = 64) -> dict:
    name = f"b_{kind}_{subs_n}"
    data = b"x" * payload
    if kind == "sync":
        subs = [o.subscriber(name, 4096) for _ in range(subs_n)]
        pub = o.publisher(name)
        call = pub.publish
    else:  # async: the non-awaitable fast path
        subs = [o.async_subscriber(name, 4096) for _ in range(subs_n)]
        pub = o.async_publisher(name, 4096)
        call = pub.publish_sync
    h = hist()
    for i in range(n):
        t = now()
        call(data)
        h.record_value(max(1, now() - t))
        if i % 1024 == 1023:
            for s in subs:
                s.drain()  # outside the timed region
    del subs, pub
    return summarize(h)


async def async_await_publish_latency(n: int, subs_n: int) -> dict:
    name = f"b_await_{subs_n}"
    subs = [o.async_subscriber(name, 4096) for _ in range(subs_n)]
    pub = o.async_publisher(name, 4096)
    h = hist()
    for i in range(n):
        t = now()
        await pub.publish(b"x" * 64)
        h.record_value(max(1, now() - t))
        if i % 1024 == 1023:
            for s in subs:
                s.drain()
    return summarize(h)


# ── B. end-to-end latency (publish -> recv in another thread / task) ────────


def e2e_sync(n: int, interval_us: int, impl: str) -> dict:
    name = f"b_e2e_{impl}_{interval_us}"
    h = hist()
    if impl == "oceanliner":
        sub, pub = o.subscriber(name, 65536), o.publisher(name)
        send, recv = pub.publish, sub.recv
    else:
        q = queue.SimpleQueue()
        send, recv = q.put, q.get
    ready = threading.Event()

    def consume():
        ready.set()
        for _ in range(n):
            m = recv()
            h.record_value(max(1, now() - int.from_bytes(m[:8], "little")))

    t = threading.Thread(target=consume)
    t.start()
    ready.wait()
    gap = interval_us / 1e6
    for _ in range(n):
        send(now().to_bytes(8, "little") + b"x" * 56)
        if gap:
            time.sleep(gap)  # releases the GIL; a spin-wait would starve the consumer for a whole switch interval
    t.join()
    return summarize(h)


async def e2e_async(n: int, interval_us: int, impl: str) -> dict:
    name = f"b_e2ea_{impl}_{interval_us}"
    h = hist()
    loop = asyncio.get_running_loop()
    if impl == "oceanliner":
        sub, pub = o.async_subscriber(name, 65536), o.async_publisher(name, 65536)
        send, recv = pub.publish_sync, sub.recv
    else:
        q: asyncio.Queue = asyncio.Queue()
        send, recv = (lambda m: loop.call_soon_threadsafe(q.put_nowait, m)), q.get

    def produce():
        gap = interval_us / 1e6
        for _ in range(n):
            send(now().to_bytes(8, "little") + b"x" * 56)
            if gap:
                time.sleep(gap)

    th = threading.Thread(target=produce)
    th.start()
    for _ in range(n):
        m = await recv()
        h.record_value(max(1, now() - int.from_bytes(m[:8], "little")))
    th.join()
    return summarize(h)


# ── C. throughput ────────────────────────────────────────────────────────────


def throughput(secs: float, payload: int, subs_n: int, impl: str) -> dict:
    name = f"b_tp_{impl}_{payload}_{subs_n}"
    data = b"x" * payload
    stop = threading.Event()
    counts = [0] * subs_n
    if impl == "oceanliner":
        subs = [o.subscriber(name, 8192) for _ in range(subs_n)]
        pub = o.publisher(name)

        def consume(i):
            s = subs[i]
            while True:
                try:
                    counts[i] += len(s.drain()) or (1 if s.recv_timeout(50) else 0)
                except TimeoutError:
                    continue  # idle: keep waiting (an exited consumer would stall the lossless publisher forever)
                except o.ChannelClosedError:
                    return

        def send():
            pub.publish_wait(data, timeout_ms=5000)  # lossless: measures sustained rate, not drop rate
    else:
        qs = [queue.SimpleQueue() for _ in range(subs_n)]

        def consume(i):
            q = qs[i]
            while not stop.is_set() or not q.empty():
                try:
                    q.get(timeout=0.05)
                    counts[i] += 1
                except queue.Empty:
                    pass

        def send():
            for q in qs:
                q.put(data)

    ts = [threading.Thread(target=consume, args=(i,)) for i in range(subs_n)]
    [t.start() for t in ts]
    sent, t0 = 0, time.perf_counter()
    while time.perf_counter() - t0 < secs:
        send()
        sent += 1
    el = time.perf_counter() - t0
    time.sleep(0.2)
    stop.set()
    if impl == "oceanliner":
        o.close(name)
    [t.join(10) for t in ts]
    return {"msgs_per_s": round(sent / el), "deliveries_per_s": round(sum(counts) / el), "MB_per_s": round(sent * payload * subs_n / el / 1e6, 1)}


# ── D. control-plane ops ─────────────────────────────────────────────────────


def ops_cost(n: int) -> dict:
    out = {}

    def time_it(label, fn):
        h = hist()
        for i in range(n):
            t = now()
            fn(i)
            h.record_value(max(1, now() - t))
        out[label] = summarize(h)

    time_it("publisher() attach+drop", lambda i: o.publisher("ctl_a"))
    keep = o.subscriber("ctl_b")
    time_it("subscriber() attach+drop (warm name)", lambda i: o.subscriber("ctl_b"))
    time_it("subscriber() attach+drop (cold name)", lambda i: o.subscriber("ctl_c"))
    time_it("close()+reopen()", lambda i: (o.close(f"ctl_d{i % 8}"), o.reopen(f"ctl_d{i % 8}")))
    time_it("list_channels() (1 live name)", lambda i: o.list_channels())
    del keep
    return out


# ── runner / report ──────────────────────────────────────────────────────────


def env_info() -> dict:
    try:
        sha = subprocess.run(["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, cwd=OUT).stdout.strip()
    except Exception:  # noqa: BLE001
        sha = "?"
    return {"python": sys.version.split()[0], "platform": platform.platform(), "machine": platform.machine(),
            "cpu_count": os.cpu_count(), "git": sha, "time": time.strftime("%Y-%m-%d %H:%M:%S")}


def run(quick: bool) -> dict:
    N = 20_000 if quick else 300_000
    NE = 2_000 if quick else 20_000
    secs = 0.5 if quick else 2.0
    R: dict = {"env": env_info(), "quick": quick}
    print("timer floor"); R["timer_floor"] = timer_floor(N)
    R["publish"] = {}
    for kind in ("sync", "async"):
        for subs_n in (0, 1, 4, 16, 64):
            print(f"publish latency {kind} subs={subs_n}")
            R["publish"][f"{kind} · {subs_n} subs"] = publish_latency(N, subs_n, kind)
    for subs_n in (1, 4):
        print(f"await publish subs={subs_n}")
        R["publish"][f"async await · {subs_n} subs"] = asyncio.run(async_await_publish_latency(N // 10, subs_n))
    R["e2e"] = {}
    for gap in (0, 200, 1000):
        for impl in ("oceanliner", "queue.SimpleQueue"):
            print(f"e2e sync {impl} gap={gap}us")
            R["e2e"][f"sync · {impl} · {gap or 'burst'}{'µs' if gap else ''}"] = e2e_sync(NE, gap, impl)
        for impl in ("oceanliner", "asyncio.Queue"):
            print(f"e2e async {impl} gap={gap}us")
            R["e2e"][f"async · {impl} · {gap or 'burst'}{'µs' if gap else ''}"] = asyncio.run(e2e_async(NE, gap, impl))
    R["throughput"] = {}
    for payload in (16, 256, 4096, 65536):
        for subs_n in (1, 4):
            for impl in ("oceanliner", "queue.SimpleQueue"):
                print(f"throughput {impl} payload={payload} subs={subs_n}")
                R["throughput"][f"{impl} · {payload}B · {subs_n} sub"] = throughput(secs, payload, subs_n, impl)
    print("control-plane ops"); R["ops"] = ops_cost(N // 10)
    return R


def compare(base: dict, new: dict, max_regress: float) -> int:
    bad = 0
    for sect, key in (("publish", "p50"), ("publish", "p99"), ("e2e", "p50"), ("e2e", "p99")):
        for k, v in new.get(sect, {}).items():
            b = base.get(sect, {}).get(k)
            if b and b[key]:
                d = (v[key] - b[key]) / b[key] * 100
                if d > max_regress:
                    bad += 1
                    print(f"REGRESSION {sect} {k} {key}: {b[key]} -> {v[key]} ns ({d:+.0f}%)")
    for k, v in new.get("throughput", {}).items():
        b = base.get("throughput", {}).get(k)
        if b and v["msgs_per_s"] < b["msgs_per_s"] * (1 - max_regress / 100):
            bad += 1
            print(f"REGRESSION throughput {k}: {b['msgs_per_s']} -> {v['msgs_per_s']} msg/s")
    return bad


def report(R: dict, path: Path) -> None:
    import plotly.graph_objects as go
    from plotly.subplots import make_subplots

    def fmt(ns):
        return f"{ns / 1000:.1f} µs" if ns >= 1000 else f"{ns} ns"

    def curve_fig(title, series, color_of=lambda k: None):
        fig = go.Figure()
        for k, v in series.items():
            xs = [1 / (1 - min(p, 99.9999) / 100) for p, _ in v["curve"]]
            fig.add_scatter(x=xs, y=[ns for _, ns in v["curve"]], name=k, mode="lines+markers", line={"color": color_of(k)} if color_of(k) else None)
        ticks = [1, 10, 100, 1e3, 1e4, 1e5]
        fig.update_layout(title=title, xaxis={"type": "log", "title": "percentile", "tickvals": ticks, "ticktext": ["0%", "90%", "99%", "99.9%", "99.99%", "99.999%"]},
                          yaxis={"type": "log", "title": "latency (ns)"}, height=460, legend={"orientation": "h", "y": -0.25})
        return fig

    def table(series):
        rows = "".join(f"<tr><td>{k}</td>" + "".join(f"<td>{fmt(v[f'p{p}'])}</td>" for p in PCTS) + f"<td>{v['n']:,}</td></tr>" for k, v in series.items())
        return "<table><tr><th></th>" + "".join(f"<th>p{p}</th>" for p in PCTS) + f"<th>samples</th></tr>{rows}</table>"

    tp = R["throughput"]
    cats = sorted({k.split(" · ", 1)[1] for k in tp}, key=lambda s: (int(s.split("B")[0]), s))
    fig_tp = make_subplots(rows=1, cols=2, subplot_titles=("messages / s (publisher side)", "deliveries / s (all subscribers)"))
    for impl in ("oceanliner", "queue.SimpleQueue"):
        fig_tp.add_bar(x=cats, y=[tp[f"{impl} · {c}"]["msgs_per_s"] for c in cats], name=impl, row=1, col=1, legendgroup=impl)
        fig_tp.add_bar(x=cats, y=[tp[f"{impl} · {c}"]["deliveries_per_s"] for c in cats], name=impl, row=1, col=2, legendgroup=impl, showlegend=False)
    fig_tp.update_layout(height=420, barmode="group", yaxis_type="log", yaxis2_type="log")

    e = env_info() if not R.get("env") else R["env"]
    parts = [
        f"<h1>oceanliner benchmarks</h1><p>{e['time']} · git {e['git']} · Python {e['python']} · {e['platform']} · {e['cpu_count']} cores"
        f"{' · <b>QUICK RUN (small samples)</b>' if R.get('quick') else ''}</p>",
        "<h2>Publish call latency (per call, HDR histogram)</h2><p>Cost of <code>publish()</code> as seen by the publisher; the clock itself costs the <i>timer floor</i> row.</p>",
        curve_fig("publish() latency distribution", {"timer floor": R["timer_floor"], **R["publish"]}).to_html(full_html=False, include_plotlyjs=True),
        table({"timer floor": R["timer_floor"], **R["publish"]}),
        "<h2>End-to-end latency (publish → receiver in another thread/task)</h2><p><code>burst</code> = no pacing (queueing dominates); µs = fixed gap between sends (pure wake-up latency).</p>",
        curve_fig("end-to-end latency distribution", R["e2e"]).to_html(full_html=False, include_plotlyjs=False),
        table(R["e2e"]),
        "<h2>Sustained throughput</h2><p>oceanliner uses lossless <code>publish_wait</code>; baseline is <code>queue.SimpleQueue</code> (one queue per subscriber).</p>",
        fig_tp.to_html(full_html=False, include_plotlyjs=False),
        "<table><tr><th></th><th>msg/s</th><th>deliveries/s</th><th>MB/s</th></tr>"
        + "".join(f"<tr><td>{k}</td><td>{v['msgs_per_s']:,}</td><td>{v['deliveries_per_s']:,}</td><td>{v['MB_per_s']}</td></tr>" for k, v in tp.items()) + "</table>",
        "<h2>Control-plane operations</h2>", table(R["ops"]),
    ]
    path.write_text("<html><head><meta charset='utf-8'><title>oceanliner bench</title><style>body{font-family:system-ui;max-width:1100px;margin:2em auto}"
                    "table{border-collapse:collapse;font-size:13px;margin:1em 0}td,th{border:1px solid #ccc;padding:3px 8px;text-align:right}td:first-child{text-align:left}</style></head><body>"
                    + "\n".join(parts) + "</body></html>")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--baseline")
    ap.add_argument("--max-regress", type=float, default=25.0)
    ap.add_argument("--report-only", help="re-render the HTML from a results json")
    a = ap.parse_args()
    (OUT / "results").mkdir(exist_ok=True)
    if a.report_only:
        report(json.loads(Path(a.report_only).read_text()), OUT / "report.html")
        return 0
    R = run(a.quick)
    (OUT / "results" / "latest.json").write_text(json.dumps(R, indent=1))
    report(R, OUT / "report.html")
    print(f"\nwrote {OUT / 'report.html'}")
    if a.baseline:
        return 1 if compare(json.loads(Path(a.baseline).read_text()), R, a.max_regress) else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
