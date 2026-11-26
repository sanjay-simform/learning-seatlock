# queue-lab load test results

Project: `apps/queue-lab` (standalone BullMQ + Redis Streams + SSE + multi-instance Socket.io playground, unrelated to seatlock).
Benchmark: `cd apps/queue-lab && pnpm exec tsx bench/load.ts [queue|stream|socket|all]` (needs Redis; spawns real processes; wipes `lab:*` afterwards).

## Setup and caveats

- One machine (12 logical cores, ~15GB RAM), Redis in Docker (`seatlock-redis-1`, host port 16379), 2 server processes (`:4011`, `:4012`), N worker processes.
- The load generators (4 Socket.io client processes, the enqueue loop) run on the same host and compete for CPU with the system under test.
- One run per configuration, no repeats, no soak test: runs last 5s (socket) to ~20s (queue). Numbers are for relative comparison on this box.
- Jobs are trivial (`durationMs` 10, 4 progress updates, simulated failure rate 0); real workloads will be slower.
- Socket latency = receive time - send time (same machine, `Date.now()`, 1 ms resolution), sampled on every 50th delivery.
- Not tested: more than 2 servers, separate hosts, a real load balancer, more than 2,000 connections, failure injection under load.

## A. BullMQ throughput vs worker count

30,000 jobs, concurrency 50 per worker, 2 servers running (each relays QueueEvents). Each job emits ~8 events (7 BullMQ + 1 stream entry).

| Workers | Enqueue (HTTP, 4 parallel x 1000/batch) | Processing, steady (20%-80% slope) | End-to-end | Events/s (x8) |
|---|---|---|---|---|
| 1 | 26,882 jobs/s | 2,769 jobs/s | 2,499 jobs/s | ~22k |
| 2 | 21,598 | 4,156 | 3,322 | ~33k |
| 4 | 23,310 | 6,257 | 4,989 | ~50k |

Throughput scales with workers, sub-linearly (4 workers = 2.3x one). The ceiling was not found.

## B. Redis Streams (consumer group)

50,000 entries appended with pipelined `XADD`, consumed by group `lab-audit` (2 servers, one consumer each, serial `XACK`).

| Metric | Result |
|---|---|
| XADD (pipelined) | 79,239 entries/s |
| Group consume + ack, end-to-end | 9,311 entries/s (drain after last add: 4,739 ms) |

## C. Socket.io fan-out across 2 servers (Redis adapter)

One sender; every message is `io.emit` to all clients on both servers. Clients split evenly across servers.

400 clients (200 per server), 5s per rate:

| Rate | Sent | Deliveries | Delivered | Deliveries/s | Latency p50 / p95 / p99 / max (ms) |
|---|---|---|---|---|---|
| 100 msg/s | 483 | 193,200 | 100% | 38,640 | 6 / 15 / 28 / 45 |
| 300 msg/s | 1,449 | 579,600 | 100% | 115,920 | 11 / 28 / 79 / 135 |
| 600 msg/s | 2,898 | 1,159,200 | 100% | 231,840 | 31 / 127 / 186 / 284 |
| 1,000 msg/s | 4,630 | 1,852,000 | 100% | 370,400 | 176 / 539 / 675 / 862 |

2,000 clients (1,000 per server), 0 connection failures:

| Rate | Sent | Deliveries | Delivered | Deliveries/s | Latency p50 / p95 / p99 / max (ms) |
|---|---|---|---|---|---|
| 50 msg/s | 236 | 472,000 | 100% | 94,400 | 20 / 120 / 153 / 191 |
| 100 msg/s | 455 | 910,000 | 100% | 182,000 | 61 / 125 / 156 / 209 |
| 200 msg/s | 926 | 1,852,000 | 100% | 370,400 | 395 / 737 / 878 / 1,065 |
| 400 msg/s | 1,244 (of 2,000 attempted) | 2,488,000 | 100% | 497,600 | 603 / 1,317 / 1,532 / 1,807 |

No message was lost in any run. Latency is the degrading dimension: p99 < 1s up to ~370k deliveries/s, > 1s at ~498k. At 400 msg/s the sender/servers could not keep the requested rate (1,244 of 2,000 sent), so that row is saturated.

## Against the assignment's targets

| Target | Result |
|---|---|
| Message queue handling 1000+ events/s | Met: BullMQ 2.8k-6.3k jobs/s (22k-50k events/s), stream group consumption 9.3k/s |
| Redis Streams with replay | Replay (`XRANGE`), consumer-group exactly-one delivery and SSE `Last-Event-ID` resume covered by `test/lab.spec.ts` |
| BullMQ with retry logic | Retry then final failure covered by `test/lab.spec.ts` (load test ran at failure rate 0) |
| Socket.io scaling across multiple servers | Met for 2 servers on one machine: 100% delivery with 2,000 clients, adapter fan-out proven in `test/lab.spec.ts` |

Untested here: XAUTOCLAIM reclaim of a dead consumer's pending entries.
