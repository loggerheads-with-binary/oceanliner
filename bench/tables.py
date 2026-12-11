"""results.json -> benchmarks/RESULTS.md (every number behind the charts, as tables).

    python -m bench.tables benchmarks/results.json benchmarks/RESULTS.md
"""

from __future__ import annotations

import json
import sys
from pathlib import Path


def t(ns):
    return f"{ns / 1e6:.1f} ms" if ns >= 1e6 else f"{ns / 1e3:.1f} µs" if ns >= 1e3 else f"{ns:.0f} ns"


def r(x):
    return f"{x / 1e6:.2f} M" if x >= 1e6 else f"{x / 1e3:.0f} k" if x >= 1e3 else f"{x:.0f}"


def table(head, rows):
    return "\n".join(["| " + " | ".join(head) + " |", "|" + "|".join("---" if i == 0 else "--:" for i in range(len(head))) + "|"] + ["| " + " | ".join(map(str, row)) + " |" for row in rows])


def main():
    R = json.loads(Path(sys.argv[1]).read_text())
    e = R["env"]
    out = [f"# Raw results\n\nGenerated {e['time']} · Python {e['python']} · {e['cpu_count']} CPUs · {e['platform']} · {'Docker' if e['in_docker'] else 'native'}"
           f"{' · QUICK RUN' if R.get('quick') else ''}\n"]
    S = {k: v for k, v in R.get("sync", {}).items() if "error" not in v}
    for k, v in R.get("sync", {}).items():
        if "error" in v:
            out.append(f"> **{k} failed:** `{v['error'].splitlines()[-1]}`\n")
    if S:
        out += ["## Threads: latency\n", table(["system", "publish() p50", "p99", "p99.9", "e2e p50", "e2e p99", "e2e p99.9", "e2e max"],
                [[k, t(v["call"]["p50"]), t(v["call"]["p99"]), t(v["call"]["p99.9"]), t(v["e2e"]["p50"]), t(v["e2e"]["p99"]), t(v["e2e"]["p99.9"]), t(v["e2e"]["p100"])] for k, v in S.items()]), ""]
        out += ["## Threads: throughput (deliveries per second; % = share of messages delivered)\n",
                table(["system", "64 B · 1 sub", "4 KB · 1 sub", "64 B · 8 subs", "delivered"],
                      [[k, r(v["tp_64B_1"]["deliveries_per_s"]), r(v["tp_4KB_1"]["deliveries_per_s"]), r(v["tp_64B_8"]["deliveries_per_s"]),
                        f"{min(v[x]['delivered_pct'] for x in ('tp_64B_1', 'tp_4KB_1', 'tp_64B_8'))}%"] for k, v in S.items() if "tp_64B_1" in v]), "",
                "_Not measured: " + ", ".join(k for k, v in S.items() if "tp_64B_1" not in v) + " (publish() skips full subscribers by design, so a rate would be meaningless)._", ""]
        out += ["## What each system is\n", table(["system", "group", "model"], [[k, v["group"], v["semantics"]] for k, v in S.items()]), ""]
    A = {k: v for k, v in R.get("async", {}).items() if "error" not in v}
    if A:
        out += ["## asyncio\n", table(["system", "e2e p50", "e2e p99", "e2e p99.9", "64 B · 1 sub", "64 B · 8 subs"],
                [[k, t(v["e2e"]["p50"]), t(v["e2e"]["p99"]), t(v["e2e"]["p99.9"]), r(v["tp_64B_1"]["deliveries_per_s"]), r(v["tp_64B_8"]["deliveries_per_s"])] for k, v in A.items()]), ""]
    P = R.get("pydantic")
    if P:
        out.append("## Pydantic flows\n")
        for size, v in P.items():
            st = v["stages_ns"]
            out += [f"### {size}\n", f"Per-stage cost (single thread): JSON serialize **{t(st['json serialize'])}**, JSON deserialize+validate **{t(st['json deserialize+validate'])}**, "
                    f"pickle {t(st['pickle serialize'])} / {t(st['pickle deserialize'])}, shallow copy {t(st['shallow copy (model_copy)'])}, deep copy {t(st['deep copy (model_copy)'])}, "
                    f"bytes channel publish+recv {t(st['bytes channel publish+recv'])}, object channel publish+recv {t(st['object channel publish+recv'])}; JSON payload {st['payload bytes']:,} B.\n",
                    table(["flow", "e2e p50", "e2e p99", "e2e max", "1→1 msgs/s", "1→8 deliveries/s"],
                          [[{"object+copy": "object+deep copy", "object+shallow": "object+shallow copy"}.get(f, f), t(v[f]["e2e_ns"]["p50"]), t(v[f]["e2e_ns"]["p99"]), t(v[f]["e2e_ns"]["p100"]), r(v[f]["tp_1x1"]["msgs_per_s"]), r(v[f]["tp_1x8"]["deliveries_per_s"])] for f in ("json", "pickle", "object", "object+shallow", "object+copy")]), ""]
    Path(sys.argv[2]).write_text("\n".join(out))


if __name__ == "__main__":
    main()
