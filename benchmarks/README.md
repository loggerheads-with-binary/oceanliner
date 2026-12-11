# oceanliner benchmarks: which one should I use?

Everything here was measured in one Docker run (Linux, aarch64, 10 vCPUs, Python 3.12) against the
alternatives people actually reach for. Raw numbers: [RESULTS.md](RESULTS.md) · data: [results.json](https://github.com/loggerheads-with-binary/oceanliner/blob/main/benchmarks/results.json) ·
re-run: `scripts/bench.sh` (see [Reproduce](#reproduce)).

## The 30-second decision

| Your situation | Use | Why (measured) |
|---|---|---|
| Parts of **one Python process** need to talk by name, and you send **Python objects** (Pydantic models, dicts, dataclasses) | **oceanliner object channel** | 9× to 870× the throughput of "serialise to JSON, send bytes, parse" (more as the model grows), and 1.7× (small) to 23× (60 KB model) lower latency. No serialisation at all. |
| Same, but you send **bytes**, or want receivers isolated from each other | **oceanliner bytes channel** | ~125 ns per `publish()`. Each subscriber gets its own copy. Slower than the object channel above ~1 KB (see Q3). |
| You need messages to **leave the process** (other processes, hosts, languages) | **Redis**, **ZeroMQ**, NATS, ... | oceanliner cannot do this. In-process is 100–500× cheaper per message, but only inside one process. |
| One producer, one consumer, **inside a single asyncio loop**, latency is what matters | **`asyncio.Queue`** | A waiting consumer wakes in ~24 µs, versus ~185 µs for oceanliner async (see Q4). |
| You just want **callbacks** in the same thread and don't mind ~1 µs per call | **blinker** or **pypubsub** | Fine and simple. 7–15× slower per publish than oceanliner, and the subscriber's code runs inside your `publish` call. |
| You need a plain **in-thread queue**, no names, no fan-out | `queue.SimpleQueue` | Fastest thing measured, but it is only a queue: no names, no fan-out, no close semantics. |

**One-line summary:** oceanliner is as fast as a bare `queue.SimpleQueue` (within 1.1–1.5×) while giving you named
channels, fan-out, close semantics and (for objects) zero-copy delivery. It is 5–15× faster than the in-process
pub/sub libraries and 100–600× faster than ZeroMQ fan-out or Redis, at the price of living inside one process.

![scorecard](charts/00_scorecard.png)

*Read it as: each cell is "how many times worse than the best result in that column". Green is best.
`oceanliner bytes channel · publish() (may skip)` is the non-blocking `publish()`; it sheds load when a
subscriber's buffer is full, so a throughput number for it would be meaningless and is left out.*

## What was measured

| System | What it is | Delivery |
|---|---|---|
| **oceanliner** bytes / object channels | named, in-process, Rust core | lossless here (`publish_wait`), as noted per chart |
| `queue.SimpleQueue` / `asyncio.Queue` | stdlib queue, one per subscriber | lossless |
| **pypubsub**, **blinker** | Python pub/sub libraries; subscribers are *callbacks run inline in the publisher's thread* | lossless |
| **ZeroMQ** PUB/SUB, `inproc` and loopback `tcp` | brokerless message sockets | lossless (HWM disabled) |
| **Redis** pub/sub | external broker over TCP, a separate container | lossless (output-buffer limit disabled) |

Rules of the test: 64-byte messages unless stated, one publisher thread, consumers in their own threads (or tasks, for
asyncio), each system on its most favourable lossless setting, **same machine, same container, same run**.
Latency is recorded per message into HDR histograms (so p99 and p99.9 are real, not averages).

## Q1. Does publishing slow my code down?

![publisher call latency](charts/01_publisher_call_latency.png)

`publish()` costs the calling thread **83–125 ns**, the same as `queue.put`. The others:

| | median | p99 | vs oceanliner |
|---|--:|--:|--:|
| oceanliner | 83–125 ns | 125–250 ns | 1× |
| ZeroMQ inproc | 375 ns | **22 µs** | 3–4× median, **~90× at p99** |
| blinker | 708 ns | 0.8 µs | 6–8× |
| pypubsub | 1.2 µs | 3.2 µs | 10–14× |
| Redis | **44 µs** | 71 µs | ~400–500× |

**Decision:** if `publish()` sits on a hot path (a request handler, a tight loop), oceanliner and a plain queue are
the only options that don't show up in a profile. ZeroMQ is fast on average but has a heavy tail.

## Q2. How fast does a message arrive?

![end to end latency](charts/02_end_to_end_latency.png)

Publisher thread to subscriber thread, one message every 0.5 ms:

| | median | p99 |
|---|--:|--:|
| blinker / pypubsub (inline callback) | 12–13 µs | 28–37 µs |
| oceanliner / `queue.SimpleQueue` | **33–40 µs** | 65–70 µs |
| ZeroMQ inproc | 66 µs | 103 µs |
| ZeroMQ tcp | 122 µs | 196 µs |
| Redis | 274 µs | 496 µs |

**Read this carefully:** oceanliner and a bare queue are *identical* here (33 vs 33 µs): that time is the operating
system waking a sleeping thread, which no in-process library can avoid. blinker and pypubsub look faster only because
they never cross a thread: your subscriber code runs inside `publish()`, so the cost shows up in Q1 instead (and a slow
subscriber stalls the publisher). Pick by *where you want the work to happen*, not by this number.
(Docker's Linux VM wakes threads slower than macOS does; natively these were ~12 µs. The ranking is the same.)

## Q3. How much can it move per second?

![throughput](charts/03_throughput.png)

Deliveries per second, every message delivered to every subscriber (lossless):

| | 64 B, 1 sub | 4 KB, 1 sub | 64 B, 8 subs |
|---|--:|--:|--:|
| `queue.SimpleQueue` | 6.3 M | 9.1 M | 15.7 M |
| **oceanliner object channel** | **5.2 M** | **7.4 M** | **14.0 M** |
| **oceanliner bytes channel** | 4.7 M | 1.0 M | 13.3 M |
| blinker | 1.3 M | 1.5 M | 2.4 M |
| pypubsub | 0.73 M | 0.89 M | 3.1 M |
| ZeroMQ tcp / inproc | 745 k / 596 k | 351 k / 384 k | **118 k / 98 k** |
| Redis | 21 k | 23 k | 25 k |

Three things to take away:

1. **Fan-out is where oceanliner pulls away.** With 8 subscribers it delivers 13–14 M/s; ZeroMQ falls to ~100 k/s
   (~130×) and Redis to 25 k/s (~550×).
2. **For payloads of ~1 KB or more, prefer the object channel even if you only have bytes.** A `bytes` object is
   immutable, so passing it by reference is safe, and it skips two copies: **7.4 M/s vs 1.0 M/s at 4 KB (7×)**.
   The bytes channel copies on publish and again on every receive; that is what buys per-subscriber isolation.
3. Under 100 bytes the two oceanliner channels are the same speed. Use whichever matches your data.

## Q4. What about asyncio?

![asyncio](charts/04_async.png)

| | median latency (waiting consumer) | 64 B, 1 sub | 64 B, 8 subs |
|---|--:|--:|--:|
| `asyncio.Queue` | **24 µs** | 1.7 M/s | 3.3 M/s |
| oceanliner async (bytes / object) | 185 µs | **1.9 M / 2.1 M/s** | **4.3 M / 4.4 M/s** |
| ZeroMQ asyncio | 107 µs | 122 k/s | 161 k/s |
| Redis asyncio | 333 µs | 25 k/s | 62 k/s |

**Honest weak spot:** when the consumer is *idle and waiting*, oceanliner async needs a hop through the Rust runtime
to wake it (~185 µs here), about 8× slower than `asyncio.Queue`. When messages are already queued (a busy
consumer, bursts) it takes a fast path and beats `asyncio.Queue` on throughput, especially with several subscribers.

**Decision:** one producer and one consumer in the same loop with a tight latency budget: use `asyncio.Queue`.
Named channels across modules, many subscribers, or producers living in other *threads* (`publish_sync`): oceanliner.

## Q5. Pydantic models: JSON bytes or the object channel?

The two flows, exactly as you would write them (also covered by
[`tests/test_pydantic_flow.py`](../tests/test_pydantic_flow.py)):

```python
# A: bytes channel
pub.publish(model.model_dump_json().encode("utf-8"))      # ...
Order.model_validate_json(sub.recv())

# B: object channel
pub.publish(model)                                         # ...
model = sub.recv()                                         # the same object
```

![pydantic flows](charts/05_pydantic_flows.png)

| Model size | JSON flow: msgs/s | object channel: msgs/s | speed-up | JSON flow: latency | object channel: latency |
|---|--:|--:|--:|--:|--:|
| small (1 line, 121 B) | 414 k | 3.9 M | **9×** | 73 µs | 43 µs |
| medium (25 lines, 1.1 KB) | 55 k | 3.2 M | **58×** | 147 µs | 43 µs |
| large (1000 lines, 43 KB) | 2 k | 1.7 M | **~870×** | 560 µs | **24 µs** |

With 8 subscribers the gap is the same or wider: the JSON flow parses the payload once *per subscriber*
(large model: 2 k deliveries/s vs 1.9 M/s).

![stage breakdown](charts/06_pydantic_stage_breakdown.png)

Where the JSON flow spends its time: encoding **0.9 / 4.5 / 141 µs** and parsing + validating **1.1 / 9 / 391 µs**
(small / medium / large), against **~85 ns** for the channel hop itself. The channel is never the bottleneck; the
serialisation is. (Pickle is no help: about the same as Pydantic's JSON for tiny models and 2.5× slower for large ones.)

### The catch: sharing, copying and validation

The object channel hands every subscriber **the same object** (`sub.recv() is model`). That is the whole speed-up, and
it has consequences. If a subscriber (or the publisher) mutates the model, everyone sees it. Choose a **copier**
(`object_subscriber(..., copier=...)`) only when you need isolation, and pick it by cost:

| Copier | Cost per message | Isolation | When |
|---|--:|---|---|
| none (default) | ~0 | none: shared object | models are treated as read-only |
| `model.model_copy()` (shallow) | **~0.6 µs**, flat in size | own top-level object; nested lists/models still shared | you mutate top-level fields only |
| `model.model_copy(deep=True)` | 4.7 µs / 43 µs / **1.6 ms** | full | **avoid: from 25 lines up it is slower than the JSON flow** (medium 358 µs vs 147 µs; large 1.9 ms vs 560 µs) |

Also different, and covered by tests:

* The copier runs at **receive** time, so it isolates subscribers from each other, not from a publisher that keeps
  mutating after `publish`. JSON serialises at publish time, so it is a true snapshot.
* The JSON flow **validates at the boundary** (`model_validate_json` rejects bad data). The object channel does not
  re-validate: what you publish is what they get, even a model built with `model_construct`.
* The object channel can carry things JSON cannot (locks, lambdas, open handles). JSON is readable by any language
  and any process; objects are not.

**Decision:** same process, trusted publisher, models treated as read-only: **object channel, no copier** (nothing is
faster). Need isolation: **shallow copy** if your mutations are top-level, otherwise the **JSON flow** beats a deep copy.
Data crosses a trust or process boundary: JSON (or Redis/ZeroMQ), no matter what.

## Limits of this comparison

* **One run**, in Docker Desktop's Linux VM. Absolute numbers differ on bare metal (thread wake-ups are ~3× faster
  natively); relative ordering was the same in a smaller native run. Treat differences under ~20% as noise, and re-run
  on your own hardware before a close call.
* The brokers were measured on loopback in one Docker network. A real network adds latency to Redis and ZeroMQ-tcp; it
  does not add to oceanliner.
* **Not measured:** memory use, CPU use, multi-process setups, durability/acknowledgements (Redis streams, Kafka,
  RabbitMQ, NATS JetStream), and the other message buses. Cross-process delivery is the one thing oceanliner cannot do.
* The Pydantic throughput figures are pipeline rates (publisher and consumer share the GIL); the consumer parses the
  JSON, which is the realistic cost of that flow.
* Lossless settings were used for every system. oceanliner's plain `publish()` is faster but can skip a slow
  subscriber's message by design; see the README for `publish_wait`.

## Reproduce

Needs only Docker. Nothing is installed on your machine.

```bash
docker compose run --rm tests     # full test suite in a clean Linux container (1,400+ tests, deterministic simulator)
scripts/bench.sh                  # all benchmarks (~12 min) -> results.json, RESULTS.md, charts/ in this folder
scripts/bench.sh --quick          # 1-minute smoke run
```

`scripts/bench.sh` starts a Redis container next to the benchmark container, runs `bench/compare.py`, renders the
charts (`bench/charts.py`) and tables (`bench/tables.py`), then copies them out. Charts embed the date, Python version,
core count and whether the run was in Docker; a `QUICK RUN` stamp appears on smoke runs so they can't be mistaken for
real ones.
