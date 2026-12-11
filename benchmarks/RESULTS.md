# Raw results

Generated 2026-12-11 08:56:52 · Python 3.12.16 · 10 CPUs · Linux-7.0.14-linuxkit-aarch64-with-glibc2.36 · Docker

## Threads: latency

| system | publish() p50 | p99 | p99.9 | e2e p50 | e2e p99 | e2e p99.9 | e2e max |
|---|--:|--:|--:|--:|--:|--:|--:|
| oceanliner bytes channel · publish() (may skip) | 83 ns | 125 ns | 167 ns | 40.5 µs | 70.0 µs | 143.2 µs | 2.2 ms |
| oceanliner bytes channel | 125 ns | 250 ns | 416 ns | 40.1 µs | 69.6 µs | 131.6 µs | 775.2 µs |
| oceanliner object channel | 83 ns | 125 ns | 167 ns | 33.3 µs | 69.8 µs | 145.3 µs | 375.3 µs |
| queue.SimpleQueue | 83 ns | 84 ns | 709 ns | 33.0 µs | 64.7 µs | 151.8 µs | 556.0 µs |
| pypubsub | 1.2 µs | 3.2 µs | 18.8 µs | 12.4 µs | 36.7 µs | 62.8 µs | 104.0 µs |
| blinker | 708 ns | 792 ns | 1.5 µs | 12.8 µs | 27.7 µs | 46.8 µs | 75.6 µs |
| ZeroMQ PUB/SUB (inproc) | 375 ns | 22.3 µs | 36.5 µs | 65.7 µs | 103.2 µs | 173.1 µs | 928.3 µs |
| ZeroMQ PUB/SUB (tcp) | 542 ns | 25.0 µs | 40.8 µs | 121.8 µs | 196.4 µs | 306.4 µs | 784.4 µs |
| Redis pub/sub (TCP) | 44.4 µs | 70.8 µs | 80.3 µs | 274.2 µs | 496.1 µs | 1.3 ms | 1.3 ms |

## Threads: throughput (deliveries per second; % = share of messages delivered)

| system | 64 B · 1 sub | 4 KB · 1 sub | 64 B · 8 subs | delivered |
|---|--:|--:|--:|--:|
| oceanliner bytes channel | 4.73 M | 1.03 M | 13.30 M | 100.0% |
| oceanliner object channel | 5.17 M | 7.44 M | 13.95 M | 100.0% |
| queue.SimpleQueue | 6.25 M | 9.14 M | 15.70 M | 100.0% |
| pypubsub | 729 k | 893 k | 3.14 M | 100.0% |
| blinker | 1.27 M | 1.49 M | 2.39 M | 100.0% |
| ZeroMQ PUB/SUB (inproc) | 596 k | 384 k | 98 k | 100.0% |
| ZeroMQ PUB/SUB (tcp) | 745 k | 351 k | 118 k | 100.0% |
| Redis pub/sub (TCP) | 21 k | 23 k | 25 k | 100.0% |

_Not measured: oceanliner bytes channel · publish() (may skip) (publish() skips full subscribers by design, so a rate would be meaningless)._

## What each system is

| system | group | model |
|---|--:|--:|
| oceanliner bytes channel · publish() (may skip) | oceanliner | named in-process channels; per-subscriber buffers |
| oceanliner bytes channel | oceanliner | named in-process channels; per-subscriber buffers |
| oceanliner object channel | oceanliner | named in-process channels; per-subscriber buffers |
| queue.SimpleQueue | stdlib | no names or fan-out: one queue per subscriber |
| pypubsub | python lib | named topics; listeners run inline in the publisher's thread |
| blinker | python lib | signals; receivers run inline in the sender's thread |
| ZeroMQ PUB/SUB (inproc) | zeromq | sockets inside one process |
| ZeroMQ PUB/SUB (tcp) | zeromq | loopback TCP, a broker-less network |
| Redis pub/sub (TCP) | redis | external broker over TCP, in another container |

## asyncio

| system | e2e p50 | e2e p99 | e2e p99.9 | 64 B · 1 sub | 64 B · 8 subs |
|---|--:|--:|--:|--:|--:|
| oceanliner async bytes | 185.1 µs | 271.9 µs | 732.7 µs | 1.93 M | 4.30 M |
| oceanliner async object | 184.6 µs | 321.0 µs | 942.1 µs | 2.14 M | 4.37 M |
| asyncio.Queue | 23.9 µs | 54.2 µs | 85.2 µs | 1.72 M | 3.30 M |
| ZeroMQ asyncio (inproc) | 107.1 µs | 186.2 µs | 317.7 µs | 122 k | 161 k |
| Redis pub/sub (asyncio, TCP) | 333.3 µs | 836.6 µs | 1.4 ms | 25 k | 62 k |

## Pydantic flows

### small (1 line, ~0.2 KB)

Per-stage cost (single thread): JSON serialize **876 ns**, JSON deserialize+validate **1.1 µs**, pickle 2.3 µs / 2.3 µs, shallow copy 584 ns, deep copy 4.6 µs, bytes channel publish+recv 88 ns, object channel publish+recv 79 ns; JSON payload 121 B.

| flow | e2e p50 | e2e p99 | e2e max | 1→1 msgs/s | 1→8 deliveries/s |
|---|--:|--:|--:|--:|--:|
| json | 73.0 µs | 110.3 µs | 253.7 µs | 414 k | 794 k |
| pickle | 66.9 µs | 140.2 µs | 444.4 µs | 182 k | 411 k |
| object | 43.4 µs | 74.3 µs | 791.0 µs | 3.89 M | 7.20 M |
| object+shallow copy | 56.7 µs | 93.9 µs | 333.6 µs | 677 k | 1.14 M |
| object+deep copy | 84.1 µs | 144.5 µs | 1.1 ms | 172 k | 182 k |

### medium (25 lines, ~1.5 KB)

Per-stage cost (single thread): JSON serialize **4.5 µs**, JSON deserialize+validate **9.0 µs**, pickle 15.1 µs / 14.5 µs, shallow copy 593 ns, deep copy 43.3 µs, bytes channel publish+recv 154 ns, object channel publish+recv 86 ns; JSON payload 1,110 B.

| flow | e2e p50 | e2e p99 | e2e max | 1→1 msgs/s | 1→8 deliveries/s |
|---|--:|--:|--:|--:|--:|
| json | 147.3 µs | 199.0 µs | 324.4 µs | 55 k | 113 k |
| pickle | 139.5 µs | 353.8 µs | 2.1 ms | 28 k | 58 k |
| object | 43.4 µs | 71.7 µs | 248.7 µs | 3.20 M | 5.71 M |
| object+shallow copy | 56.7 µs | 86.9 µs | 164.4 µs | 479 k | 627 k |
| object+deep copy | 357.6 µs | 420.4 µs | 779.3 µs | 19 k | 21 k |

### large (1000 lines, ~60 KB)

Per-stage cost (single thread): JSON serialize **140.6 µs**, JSON deserialize+validate **390.6 µs**, pickle 624.6 µs / 688.7 µs, shallow copy 581 ns, deep copy 1.6 ms, bytes channel publish+recv 1.2 µs, object channel publish+recv 87 ns; JSON payload 42,693 B.

| flow | e2e p50 | e2e p99 | e2e max | 1→1 msgs/s | 1→8 deliveries/s |
|---|--:|--:|--:|--:|--:|
| json | 559.6 µs | 1.1 ms | 4.8 ms | 2 k | 2 k |
| pickle | 1.4 ms | 5.3 ms | 6.3 ms | 716 | 1 k |
| object | 24.3 µs | 46.8 µs | 116.9 µs | 1.74 M | 1.87 M |
| object+shallow copy | 56.3 µs | 78.2 µs | 166.1 µs | 391 k | 468 k |
| object+deep copy | 1.9 ms | 5.3 ms | 6.0 ms | 503 | 487 |
