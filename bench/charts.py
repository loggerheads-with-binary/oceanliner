"""results.json -> PNG charts (what the benchmarks README embeds).

    python -m bench.charts benchmarks/results.json benchmarks/charts
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

COLORS = {"oceanliner": "#0f9d8f", "stdlib": "#9aa0a6", "python lib": "#6b7fd7", "zeromq": "#f29b38", "redis": "#d6453d"}
FLOW_COLORS = {"json": "#6b7fd7", "pickle": "#9aa0a6", "object": "#0f9d8f", "object+shallow": "#5bbdb2", "object+copy": "#b4e1dc"}
plt.rcParams.update({"figure.dpi": 140, "axes.spines.top": False, "axes.spines.right": False, "font.size": 9, "axes.grid": True,
                     "grid.alpha": 0.25, "axes.axisbelow": True})


def t(ns):
    return f"{ns / 1e6:.1f} ms" if ns >= 1e6 else f"{ns / 1e3:.1f} µs" if ns >= 1e3 else f"{ns:.0f} ns"


def rate(x):
    return f"{x / 1e6:.1f} M" if x >= 1e6 else f"{x / 1e3:.0f} k" if x >= 1e3 else f"{x:.0f}"


def foot(fig, R):
    e = R["env"]
    fig.text(0.01, 0.005, f"{e['time']} · Python {e['python']} · {e['cpu_count']} cores · {'Docker' if e['in_docker'] else 'native'} · {e['machine']}"
             + (" · QUICK RUN" if R.get("quick") else ""), fontsize=6.5, color="#777")


def ok(d):
    return {k: v for k, v in d.items() if "error" not in v}


def hbar(ax, names, vals, groups, fmt, xlabel, log=True, whisk=None, order=None):
    """`order`: row order (indices into names); pass the same one to every panel that shares a y axis."""
    order = np.argsort(vals)[::-1] if order is None else order
    y = np.arange(len(names))
    ax.barh(y, [vals[i] for i in order], color=[COLORS.get(groups[i], "#999") for i in order], height=0.62)
    if whisk:
        for yy, i in zip(y, order):
            ax.plot([vals[i], whisk[i]], [yy, yy], color="#333", lw=1)
            ax.plot(whisk[i], yy, "|", color="#333", ms=8)
    ax.set_yticks(y, [names[i] for i in order])
    if log:
        ax.set_xscale("log")
    mx = max(max(vals), max(whisk or [0]))
    for yy, i in zip(y, order):
        ax.text((whisk[i] if whisk else vals[i]) * (1.12 if log else 1.01), yy, fmt(vals[i]), va="center", fontsize=8, fontweight="bold" if groups[i] == "oceanliner" else None)
    ax.set_xlabel(xlabel)
    if log:
        ax.set_xlim(right=mx * 6)
    ax.invert_yaxis()


def legend(fig):
    from matplotlib.patches import Patch

    fig.legend(handles=[Patch(color=c, label=g) for g, c in COLORS.items()], loc="lower right", ncol=5, fontsize=7, frameon=False, bbox_to_anchor=(0.99, 0.0))


def chart_call(R, out):
    S = ok(R["sync"])
    names, groups = list(S), [v["group"] for v in S.values()]
    fig, ax = plt.subplots(figsize=(8.5, 4.2))
    hbar(ax, names, [v["call"]["p50"] for v in S.values()], groups, t, "time publish() holds the calling thread · bar = median, whisker = p99 · log scale",
         whisk=[v["call"]["p99"] for v in S.values()])
    ax.set_title("1 · Publisher cost: how long does send() block your code?", loc="left", fontweight="bold")
    legend(fig)
    foot(fig, R)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(out / "01_publisher_call_latency.png")
    plt.close(fig)


def chart_e2e(R, out):
    S = ok(R["sync"])
    names, groups = list(S), [v["group"] for v in S.values()]
    fig, ax = plt.subplots(figsize=(8.5, 4.2))
    hbar(ax, names, [v["e2e"]["p50"] for v in S.values()], groups, t, "publish → subscriber receives (1 pub, 1 sub, paced) · bar = median, whisker = p99 · log scale",
         whisk=[v["e2e"]["p99"] for v in S.values()])
    ax.set_title("2 · End-to-end latency across threads", loc="left", fontweight="bold")
    legend(fig)
    foot(fig, R)
    fig.tight_layout(rect=(0, 0.03, 1, 1))
    fig.savefig(out / "02_end_to_end_latency.png")
    plt.close(fig)


def chart_tp(R, out):
    S = {k: v for k, v in ok(R["sync"]).items() if "tp_64B_1" in v}
    names, groups = list(S), [v["group"] for v in S.values()]
    fig, axes = plt.subplots(1, 3, figsize=(13, 4.2), sharey=True)
    order = np.argsort([v["tp_64B_1"]["deliveries_per_s"] for v in S.values()])[::-1]  # one row order for all panels
    for ax, key, title in zip(axes, ("tp_64B_1", "tp_4KB_1", "tp_64B_8"), ("64 B messages, 1 subscriber", "4 KB messages, 1 subscriber", "64 B messages, 8 subscribers")):
        vals = [v[key]["deliveries_per_s"] for v in S.values()]
        hbar(ax, names, vals, groups, rate, "deliveries / second (log)", order=order)
        ax.set_title(title, loc="left", fontsize=9)
    fig.suptitle("3 · Sustained throughput (lossless settings, higher is better)", x=0.01, ha="left", fontweight="bold")
    for ax in axes[1:]:
        ax.tick_params(labelleft=False)
    legend(fig)
    foot(fig, R)
    fig.tight_layout(rect=(0, 0.03, 1, 0.95))
    fig.savefig(out / "03_throughput.png")
    plt.close(fig)


def chart_async(R, out):
    S = ok(R["async"])
    names, groups = list(S), [v["group"] for v in S.values()]
    fig, axes = plt.subplots(1, 3, figsize=(13, 3.6), sharey=True)
    order = np.argsort([v["tp_64B_1"]["deliveries_per_s"] for v in S.values()])[::-1]  # one row order for all panels
    hbar(axes[0], names, [v["e2e"]["p50"] for v in S.values()], groups, t, "median end-to-end latency (log, lower is better)", whisk=[v["e2e"]["p99"] for v in S.values()], order=order)
    axes[0].set_title("latency (whisker = p99)", loc="left", fontsize=9)
    hbar(axes[1], names, [v["tp_64B_1"]["deliveries_per_s"] for v in S.values()], groups, rate, "deliveries / s (log, higher is better)", order=order)
    axes[1].set_title("throughput, 1 subscriber", loc="left", fontsize=9)
    hbar(axes[2], names, [v["tp_64B_8"]["deliveries_per_s"] for v in S.values()], groups, rate, "deliveries / s (log, higher is better)", order=order)
    axes[2].set_title("throughput, 8 subscribers", loc="left", fontsize=9)
    for ax in axes[1:]:
        ax.tick_params(labelleft=False)
    fig.suptitle("4 · asyncio (producer and consumers in one event loop)", x=0.01, ha="left", fontweight="bold")
    legend(fig)
    foot(fig, R)
    fig.tight_layout(rect=(0, 0.04, 1, 0.94))
    fig.savefig(out / "04_async.png")
    plt.close(fig)


DISPLAY = {"object+copy": "object + deep copy", "object+shallow": "object + shallow copy"}


def grouped(ax, sizes, series, getter, fmt, ylabel):
    w = 0.8 / len(series)
    x = np.arange(len(sizes))
    for i, (flow, color) in enumerate(series.items()):
        vals = [getter(s, flow) for s in sizes]
        b = ax.bar(x + i * w - 0.4 + w / 2, vals, w, label=DISPLAY.get(flow, flow), color=color)
        for r, v in zip(b, vals):
            ax.text(r.get_x() + r.get_width() / 2, v * 1.15, fmt(v), ha="center", fontsize=6.5, rotation=90, va="bottom")
    ax.set_xticks(x, [s.split(" (")[0] + "\n(" + s.split(" (")[1] for s in sizes], fontsize=8)
    ax.set_yscale("log")
    ax.set_ylabel(ylabel)
    ax.margins(y=0.35)


def chart_pydantic(R, out):
    P = R["pydantic"]
    sizes = list(P)
    fig, axes = plt.subplots(1, 3, figsize=(14, 4.3))
    grouped(axes[0], sizes, FLOW_COLORS, lambda s, f: P[s][f]["e2e_ns"]["p50"], t, "median latency (log, lower is better)")
    axes[0].set_title("end-to-end latency: publish → usable model", loc="left", fontsize=9)
    grouped(axes[1], sizes, FLOW_COLORS, lambda s, f: P[s][f]["tp_1x1"]["msgs_per_s"], rate, "messages / s (log, higher is better)")
    axes[1].set_title("throughput, 1 publisher → 1 subscriber", loc="left", fontsize=9)
    grouped(axes[2], sizes, FLOW_COLORS, lambda s, f: P[s][f]["tp_1x8"]["deliveries_per_s"], rate, "deliveries / s (log, higher is better)")
    axes[2].set_title("throughput, 1 publisher → 8 subscribers", loc="left", fontsize=9)
    axes[0].legend(fontsize=7, loc="upper left")
    fig.suptitle("5 · Pydantic model: JSON-bytes flow vs object channel", x=0.01, ha="left", fontweight="bold")
    foot(fig, R)
    fig.tight_layout(rect=(0, 0.03, 1, 0.94))
    fig.savefig(out / "05_pydantic_flows.png")
    plt.close(fig)


def chart_stages(R, out):
    P = R["pydantic"]
    sizes = list(P)
    fig, axes = plt.subplots(1, len(sizes), figsize=(13, 3.9))
    for ax, s in zip(axes, sizes):
        st = P[s]["stages_ns"]
        rows = {
            "JSON flow": [("serialize\n(dump_json+encode)", st["json serialize"], "#6b7fd7"), ("channel", st["bytes channel publish+recv"], "#0f9d8f"), ("deserialize\n+validate", st["json deserialize+validate"], "#b5bff0")],
            "object flow": [("channel", st["object channel publish+recv"], "#0f9d8f")],
            "object+shallow": [("channel", st["object channel publish+recv"], "#0f9d8f"), ("shallow copy", st["shallow copy (model_copy)"], "#f0c7a0")],
            "object+deep copy": [("channel", st["object channel publish+recv"], "#0f9d8f"), ("deep copy", st["deep copy (model_copy)"], "#e8a8a3")],
        }
        for i, (lbl, parts) in enumerate(rows.items()):
            left = 0
            for pl, v, c in parts:
                ax.barh(i, v, left=left, color=c, label=pl if i == 0 or pl.endswith("copy") else None)
                left += v
            ax.text(left * 1.1, i, t(left), va="center", fontsize=8, fontweight="bold")
        ax.set_yticks(range(len(rows)), list(rows))
        ax.set_xscale("log")
        ax.set_xlim(30, max(sum(v for _, v, _ in p) for p in rows.values()) * 12)
        ax.invert_yaxis()
        ax.set_title(s.split(" (")[0] + f"  ({st['payload bytes']:,} B as JSON)", loc="left", fontsize=9)
        ax.set_xlabel("cost per message (log)")
    from matplotlib.patches import Patch

    fig.legend(handles=[Patch(color=c, label=l) for l, c in (("serialize (dump_json + encode)", "#6b7fd7"), ("channel", "#0f9d8f"), ("deserialize + validate", "#b5bff0"),
                                                             ("shallow copy", "#f0c7a0"), ("deep copy", "#e8a8a3"))], loc="lower center", ncol=5, fontsize=7.5, frameon=False, bbox_to_anchor=(0.5, 0.05))
    fig.suptitle("6 · Where the time goes, per message (one thread, no contention)", x=0.01, ha="left", fontweight="bold")
    foot(fig, R)
    fig.tight_layout(rect=(0, 0.1, 1, 0.93))
    fig.savefig(out / "06_pydantic_stage_breakdown.png")
    plt.close(fig)


def chart_scorecard(R, out):
    """One glance: how many times slower than the best in-process option (1.0 = best)."""
    S = ok(R["sync"])
    cols = [("publish() cost\n(median)", lambda v: v["call"]["p50"], True), ("end-to-end\nlatency (median)", lambda v: v["e2e"]["p50"], True),
            ("end-to-end\nlatency (p99)", lambda v: v["e2e"]["p99"], True), ("throughput\n64 B, 1 sub", lambda v: v["tp_64B_1"]["deliveries_per_s"], False),
            ("throughput\n4 KB, 1 sub", lambda v: v["tp_4KB_1"]["deliveries_per_s"], False), ("fan-out\n8 subs", lambda v: v["tp_64B_8"]["deliveries_per_s"], False)]
    names = list(S)

    def val(v, f):
        try:
            return f(v)
        except KeyError:
            return np.nan  # not measured (lossy by design)

    M = np.array([[val(S[n], f) for _, f, _ in cols] for n in names], dtype=float)
    ratio = np.zeros_like(M)
    for j, (_, _, lower) in enumerate(cols):
        ratio[:, j] = M[:, j] / np.nanmin(M[:, j]) if lower else np.nanmax(M[:, j]) / M[:, j]
    fig, ax = plt.subplots(figsize=(10.5, 0.55 * len(names) + 1.6))
    cmap = plt.get_cmap("RdYlGn_r").copy()
    cmap.set_bad("#e6e6e6")  # not measured
    ax.imshow(np.ma.masked_invalid(np.log10(ratio)), cmap=cmap, vmin=0, vmax=3, aspect="auto")
    ax.grid(False)
    for i in range(len(names)):
        for j, (_, f, lower) in enumerate(cols):
            if np.isnan(M[i, j]):
                ax.text(j, i, "not measured\n(lossy by design)", ha="center", va="center", fontsize=6.5, color="#555")
                continue
            ax.text(j, i, ("best" if ratio[i, j] < 1.05 else f"{ratio[i, j]:.0f}×" if ratio[i, j] >= 10 else f"{ratio[i, j]:.1f}×") + f"\n{t(M[i, j]) if lower else rate(M[i, j]) + '/s'}",
                    ha="center", va="center", fontsize=7, color="black")
    ax.set_xticks(range(len(cols)), [c[0] for c in cols], fontsize=8)
    ax.set_yticks(range(len(names)), names)
    ax.xaxis.tick_top()
    ax.set_title("0 · Scorecard: how many times worse than the best in each column (green = best)", loc="right", y=1.12, fontweight="bold", fontsize=9)
    foot(fig, R)
    fig.tight_layout(rect=(0, 0.02, 1, 1))
    fig.savefig(out / "00_scorecard.png")
    plt.close(fig)


def main():
    src, out = Path(sys.argv[1]), Path(sys.argv[2])
    out.mkdir(parents=True, exist_ok=True)
    R = json.loads(src.read_text())
    if "sync" in R:
        for f in (chart_scorecard, chart_call, chart_e2e, chart_tp):
            f(R, out)
    if "async" in R:
        chart_async(R, out)
    if "pydantic" in R:
        chart_pydantic(R, out)
        chart_stages(R, out)
    print("charts ->", out)


if __name__ == "__main__":
    main()
