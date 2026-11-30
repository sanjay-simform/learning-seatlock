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

---

# Stress tests (second pass)

Same machine and caveats as above (one run each, loadgen on the same host). Run: `pnpm exec tsx bench/load.ts stress-ceiling | stress-queue | stress-stream | stress-socket` from `apps/queue-lab`.

## S1. BullMQ ceiling: 8 workers, concurrency 100, 100,000 jobs

| Metric | Result |
|---|---|
| Drain time | 12.7 s = **7,382 jobs/s** (~59k events/s at ~8 events/job) |
| Queue state after | waiting 0, active 0, delayed 0 |
| Worker attempts | exactly 100,000 (no loss, no duplicate execution) |
| Events seen by the bench's `QueueEvents` | 93,805 (6.2% fewer) |

Measurement lesson: the first run of this test reported "6,084 lost / 328 jobs/s / timed out". It was a measurement artifact: BullMQ's events stream is capped (~10k entries), so a `QueueEvents` listener that falls behind under a flood silently misses events. Correctness is now judged from queue state in Redis plus worker attempt counters. **Consequence for the app: under a flood the UI's live job feed (which relays `QueueEvents`) can miss events; the queue itself loses nothing.**

## S2. Heavy failures: 50% per-attempt failure, 3 attempts with backoff, 20,000 jobs, 4 workers

6.0 s (3,335 jobs/s). Final failures 2,554 = 12.8% (expected 0.5^3 = 12.5%); completed 17,446; nothing left in the queue; 0 duplicate finals.

## S3. Worker crash: 4 workers, 2 SIGKILLed at 30% progress, 20,000 jobs of ~100 ms

All 20,000 completed, 0 failed, 0 duplicate finals. 100 `stalled` events (= 2 killed workers x 50 in-flight jobs) were recovered by the surviving workers; the run took 59 s instead of ~20 s because stalled jobs are only detected on BullMQ's 30 s stalled-check interval.

## S4. Stream consumer killed mid-delivery (XAUTOCLAIM)

30,000 entries, server A SIGKILLed while draining. Up to 40 entries were delivered but un-acked (pending max 40). Server B reclaimed them (idle > 10 s); everything acked 12.2 s after the last add, final pending 0, lag 0. This closes the "reclaim not tested" gap listed above.

## S5. Socket.io: 10,000 connections across 2 servers (5,000 each, 0 failures)

| Rate | Sent | Deliveries | Delivered | Deliveries/s | Latency p50 / p95 / p99 / max (ms) |
|---|---|---|---|---|---|
| 10 msg/s | 77 | 770,000 | 100% | 96,250 | 54 / 120 / 161 / 213 |
| 20 msg/s | 140 | 1,400,000 | 100% | 175,000 | 134 / 338 / 398 / 461 |
| 40 msg/s | 312 | 3,120,000 | 100% | 390,000 | 972 / 1,809 / 2,090 / 2,485 |
| 80 msg/s | 556 | 4,665,963 | 83.9% | 583,245 | 2,251 / 4,344 / 5,063 / 5,676 |

Findings:
- 10,000 concurrent connections were accepted with no failures (not pushed further; memory on the box was ~2.6 GB available afterwards).
- Latency p99 stays under 1 s up to ~175k deliveries/s at 10k clients, and under ~400k deliveries/s at 2k clients. The knee is fan-out volume (messages/s x clients), not connection count.
- At 80 msg/s x 10k clients (800k deliveries/s offered) the system saturates: the sender only got 556 of ~640 attempted messages out, latency reached 5 s, and 16% of deliveries had not landed when counting stopped (2 s after sending ended), so that row is a backlog, not necessarily permanent loss.

## Summary of limits found on this machine

| Area | Limit observed |
|---|---|
| BullMQ | ≥ 7.4k jobs/s with 8 workers (ceiling not reached on the Redis side); at-least-once with no loss through worker SIGKILL, recovery gated by the 30 s stalled check |
| Streams | ~9.3k entries/s consumed by the group (serial XACK per entry per server); consumer-crash recovery works |
| Socket.io | 10k connections OK; ~400k-500k deliveries/s sustainable per box; beyond that latency climbs into seconds and backlog builds |
| UI event feed | lossy above ~25k events/s because it relays BullMQ's capped events stream |

---

# Bulk mailer (`src/mail/`)

Same machine and caveats (one run each, loadgen + fake SMTP + Redis on the same host). Design and run commands: `apps/queue-lab/CLAUDE.md`.

| Run | Setup | Result |
|---|---|---|
| Smoke | 20k recipients, bounce 1% / flaky 2%, 2 workers x concurrency 2, limit 600k/min | done in ~14 s = ~1.4k mails/s; 19,800 sent, 200 bounced -> DLQ; counts exact |
| Stress | 100k recipients, same worker setup | ~80 s (~1.2k mails/s); counts exact; fake SMTP accepted exactly 97,000 (3% bounced/dead never accepted) |
| Provider cap | fake SMTP cap 100 per 2 min, 4 workers, 1M-recipient campaign (cancelled after observation) | UI limit 50/min: 100 sent in 119 s, ~0 throttled. UI limit 600/min: 469 `450 4.7.1` throttled in 60 s |

Findings:
- The shared Redis token bucket holds the configured rate across workers; a UI limit change reaches only batches enqueued after it (test-proven).
- A sender configured above the provider cap gets 450s, burns retries and lands in the DLQ; keep the UI limit <= the provider cap. There is no automatic slow-down on 450s, and a throttled recipient is retried only after its 500-recipient batch pass ends.
- A literal 1M run at 100 mails / 2 min would take ~14 days; it was not run to completion.
- First 100k attempt showed doubled counters: two stress scripts ran concurrently (harness error), not a duplicate-send bug; the clean rerun is the number above.
