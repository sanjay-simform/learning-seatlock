# Phase 9 test report: scale + chaos

Date: 2026-11-23. Branch `phase/9-scale-chaos`, merged to `master` as `b58ec76`.
Every number below was measured on this one machine during Phase 9; nothing is estimated.
The roadmap Results log (`.claude/rules/roadmap.md`, "Phase 9") is the short form of this report.

## 1. Environment and method

| | |
|---|---|
| Machine | 12 logical cores, 15.6GB RAM, shared by everything below and by the load generator |
| Stack | Compose infra (Kafka 4.1.1 single node, 512MB heap; Postgres 17; Redis 8; RabbitMQ 4.2.9); the 6 services run natively via `./x up` |
| Load tool | k6 v2.4.0 (binary in `~/.local/bin`, checksum verified) |
| Ground truth | `events.v1` replayed by `tools/scripts/src/tally-events.ts`, never HTTP responses or the read model |
| Runs | One run per scenario unless stated. No repeats, no confidence intervals. Numbers are for relative comparison on this box. |

Hold TTL was the default 300s throughout, so a run's holds expire about 5 minutes later and the writer then handles one `ExpireHold` per hold.

## 2. Test scenarios and results

### 2.1 Oversell proof (`tools/k6/oversell.js`, run via `tools/k6/run-oversell.sh`)

200 VUs race to hold one seat (`A-1`) of a freshly seeded performance.

| Metric | Result |
|---|---|
| Requests accepted (HTTP 202) | 200 / 200 |
| HTTP duration | avg 152.8ms, p95 229.1ms, max 237.7ms |
| `SeatsHeld` in `events.v1` | **1** |
| `SeatsHeldRejected` | **199**, all `SEAT_NOT_AVAILABLE` |
| Oversold seats | **0** |

Verdict: PASS. Not mutation-checked (a deliberately broken writer was not run against it).

### 2.2 Onsale through the waiting room (`tools/k6/onsale.js`)

200 VUs, gate on (`WAITING_ROOM_ENABLED=true`); workflow admission tick 1s, batch 10, capacity 100, TTL 120s.

| Metric | Result |
|---|---|
| Admitted | 200 / 200 |
| Checks | 800 / 800 (join 202, token received, hold without token 401, hold with token 202) |
| Join-to-token | min 2.13s, median 11.53s, avg 11.61s, p90 19.14s, **p95 20.12s**, max 21.09s |
| HTTP duration | p95 18.5ms (9,828 requests, 465/s) |
| `http_req_failed` | 9.28% (913 / 9,828) |

The 9.28% is expected, not errors: the script's own token-less hold (a required 401) plus polls before the ticket is projected. The 20s p95 matches 200 users / 10 per tick = 20 ticks. FIFO order is not asserted by k6 (it is proven by the workflow e2e).
Verdict: PASS.

### 2.3 Sustained write load (`tools/k6/lag.js`, run via `tools/k6/run-lag.sh [rate] [seconds]`)

Constant arrival rate of holds on distinct seats of a one-row performance. This scenario exposed the real bottlenecks, so the table is the history of runs in order. "Writer held" is the count of `SeatsHeld` in `events.v1` for that run.

| # | State of the system | Offered | Accepted (rate) | k6 checks | HTTP p95 | Dropped by k6 | Writer result |
|---|---|---|---|---|---|---|---|
| 1 | Baseline, gate still on from the onsale run | 500/s | 15,001 (500/s) | **0%** (all 401) | 1.6ms | 0 | invalid run, discarded |
| 2 | Baseline, gate off | 500/s | 15,001 (500/s) | 100% | 4.6ms | 0 | 11,163 held minutes later (still draining) |
| 3 | Baseline | ~2000/s | 59,265 (1,975/s) | 100% | 90.1ms | 736 | **0 of 59,265** held when checked; writer ran ~53 cmds/s |
| 4 | In-place `apply` + hold index | ~2000/s | 59,609 (1,987/s) | 100% | 43.1ms | 392 | 29,434 held after 600s: did not catch up (group flapping, see 3.4) |
| 5 | + `linger.ms=0` | ~2000/s | 59,640 (1,988/s) | 100% | 49.0ms | 361 | 3,687 held when checked: group flapping every ~60s |
| 6 | + coalesced offset commits (final code) | ~2000/s | 58,840 (1,960/s) | 100% | 118.4ms (avg 56.6ms, max 5.49s) | 1,159 | **58,840 held, 0 rejected, 0 oversold**, caught up |
| 7 | Same code, rerun after merge, projector backlog ~455k at start | ~2000/s | 54,032 (1,797/s) | 100% | 246.6ms (avg 178.3ms, max 17.13s) | 5,988 | **54,032 held, 0 rejected, 0 oversold**, caught up 107s after load ended |

Reading run 7: it is worse than run 6 on HTTP latency and dropped iterations because the projectors carried a ~455k-event backlog from earlier load and chaos runs and ran flat out on the same CPUs; the cause was not isolated.

Projector lag in run 7 (after the writer finished): Postgres group 368,936 -> 367,641 in 10s (draining ~130 events/s); Redis group 490,428 -> 493,504 in 10s (rising). The pre-existing backlog dominates, so run 7 cannot show projection lag under load in isolation. The earlier "lag <= 1 event" reading (runs 2 and 3) only described the projectors and hid the writer backlog.

Verdict: the k6 checks pass in every valid run. The system-side result is the final writer figure of about 490 holds/s sustained (section 3.1), well under the ~2000/s offered, so the writer only caught up by draining a backlog after the load ended.

## 3. Bottlenecks found and fixed

### 3.1 Writer throughput: 53 -> ~490 commands/s

Measured symptom: 530 commands per 10s with ~160k seats on the writer's partitions (17ms median, 52ms p95 between commands), against 2000/s offered.

| Cause | Measurement | Fix |
|---|---|---|
| `apply()` copied the whole partition-wide seat map (`{...state}`) per event | apply(SeatsHeld) per op: 0.74ms @2k seats, 8.75ms @20k, 88.1ms @100k, 189.0ms @200k | `applyInPlace` (one mutating implementation; the pure `apply` is a copy-once wrapper) |
| `readSnapshot` re-spread the state per seat (restore O(seats^2)) | writer pinned at 100% CPU for 10+ min restarting with ~160k seats | fill in place |
| `decide(ExpireHold/ConfirmReservation)` scanned every key of the partition | ~50 `ExpireHold`/s at 160k seats; an expiry storm starved new holds | derived `performance -> holdId -> seat keys` index (`WeakMap` keyed by state identity; state shape and snapshots unchanged) |
| Awaited produce per command with librdkafka's default `linger.ms=5` | sequential awaited send 6.50ms (default) vs 1.23ms (`linger.ms=0`), same acks | `linger.ms=0` on the writer producer only |
| One OffsetCommit per command | commit round-trip grew 6ms -> 1.6s -> 15s while processing: 4,506 commits, p50 4,555ms, p99 12,240ms, max 12,485ms, 4,043 of them > 1s; one heartbeat took 3,053ms | coalesced commits (below) |

After the fixes: 4,521 / 4,885 / 4,933 commands per consecutive 10s window (~490/s), no stalls.

### 3.2 Consumer group flapping (root cause: commit flood)

Symptom: with ~234k seats the seat-writer's member was dropped and rejoined roughly every 60-70s; each time all partitions re-restored (~35s with no commands processed) and commands were redelivered. It reproduced after a clean `./x down` / `./x up` with no new load.

Found with temporary librdkafka debug (`cgrp,consumer,protocol`): the single-node group coordinator answers about 100 commits/s; the writer committed after every command, so a queue built, heartbeats (same coordinator) timed out the 6s session, and the member was dropped. It only appeared once the other fixes pushed the writer past ~100 commands/s.

Fix: `PartitionedCommandConsumer` coalesces commits (latest offset per partition, flushed 200ms after the first pending one, `commitSync` on revoke and stop).

| | Before | After |
|---|---|---|
| Commits in the measured window | 4,506 | 152 |
| Commit round-trip | p50 4,555ms, max 12,485ms | p50 5.3ms, max 9.6ms |
| Member failures | one about every 60-70s | none in 6 minutes of load |

Trade-off: a hard crash now redelivers up to ~200ms of already-handled commands instead of one. `EventConsumer` (the projectors) had the same commit flood plus a memory problem, fixed later (section 3.5).

### 3.3 Stadium profile (50k seats)

`SEAT_PROFILE=theatre|arena|stadium` seeds 2k / 20k / 50k seats (grids 40x50, 100x200, 250x200). Theatre and arena seeded fine; stadium failed twice:

| Failure | Cause | Fix |
|---|---|---|
| `Broker: Message size too large` | one `SeedPerformance` is ~1.7MB; broker limit was 1MB | `KAFKA_MESSAGE_MAX_BYTES=8388608` (compose, container recreated, volume kept) and `KafkaProducer` default `message.max.bytes` 8MB |
| Postgres projector crash loop (`bind message has 54464 parameter formats but 0 parameters`) | one 50k-row upsert exceeds Postgres's 65,535 bind-parameter limit | `seat-projection.repository` chunks upserts and updates by 5,000 |

Verified: stadium seed projected 50,000 seats to Redis (49,997 AVAILABLE, 3 HELD in the check) with group lag 0.

### 3.4 Gap D (crash-redelivery of a handled hold)

Found by the concurrency audit as widened by the coalesced commits: after a SIGKILL (no revoke snapshot) restore rebuilt state from events but not the idempotency keys, so a retried or redelivered hold with the same key was answered `SEAT_NOT_AVAILABLE` for the buyer who already held the seat (or could recreate an expired hold). Fixed test-first: the new `kill-the-writer` case (hold, SIGKILL, restart, resend the same key) failed with a `SeatsHeldRejected` for the owning buyer, and passes after `restorePartition` records the `holdId` of every replayed `SeatsHeld` / `SeatsHeldRejected`.

The concurrency auditor found no way for two buyers to hold one seat in any of the changed code (read-only review, it did not run tests).

### 3.5 Projectors: out-of-memory crash and commit lag (`EventConsumer`)

Found while investigating why projector lag never drained after the lag runs (~455k events behind, ~100 events/s apparent drain). Two bugs, not slow handlers:

| Bug | Evidence | Fix |
|---|---|---|
| Flowing-mode consume with an unbounded promise chain: no backpressure, the whole backlog was buffered in memory | RSS 3.7GB within ~40s of a restart; `FATAL ERROR: Ineffective mark-compacts near heap limit ... JavaScript heap out of memory` at ~4GB; the Nx serve wrapper then waited for changes, so the projector stayed dead ~15 minutes unnoticed | one batch at a time, handled in order, before the next fetch |
| One OffsetCommit per message | Redis group processed ~5,500 events/s but committed lag fell only ~180/s; Postgres ~1,000/s processed vs ~500/s lag drain; after each crash everything since the last commit was re-read, so it never converged | shared `OffsetCommitter` (coalesced commits, sync flush on stop), also used by `PartitionedCommandConsumer` |

After: projector RSS 400-570MB and flat; committed lag tracks processing (Redis group 368k -> 84k in ~60s, drained in ~2.5 min; Postgres ~1k events/s drained ~290k in ~8 min); no crash. New unit specs: `event-consumer.spec.ts` (no next fetch until the batch is handled; coalesced commits and sync flush on stop) and `offset-committer.spec.ts`. `@seatlock/messaging` and `@seatlock/projector` test targets pass uncached.

The earlier statement that the Redis group was "the slower one" was this artifact, not Redis: it simply had the larger backlog and the worse commit starvation.

### 3.6 Snapshot compaction and write amplification

Root cause of the slow writer restart: `snapshots.v1` is a compacted topic, but compaction only cleans closed segments and the default closes one after 1GB or 7 days, so each partition kept one huge active segment full of superseded snapshots; and every snapshot row carries a whole performance (a 60k-seat one is ~3MB), written every 500 commands, so a busy partition produced one per second.

| Change | Detail |
|---|---|
| Topic config | `segment.ms=300000`, `min.cleanable.dirty.ratio=0.1` on creation (`SNAPSHOT_TOPIC_CONFIG`); dev topic altered with a host-network `kafka-configs`; a segment rolls only on the next append, so idle partitions needed one (identical idempotency row re-appended) |
| Dirty tracking | rows are written only for performances with a state-changing event since their last row (dirty set per partition, cleared after a fully produced snapshot) |
| Time gate | a periodic snapshot also waits at least 30s since the partition's last one; the revoke-time snapshot is never gated |

| Measured (dev topic) | Before | After |
|---|---|---|
| `snapshots.v1` partition sizes (MB, partitions 0-5) | 532 / 308 / 314 / 58 / 8 / 144 | 15 / 5 / 5 / 4 / 8 / 5 |
| `readSnapshot` partitions 0 / 1 / 2 | 14.4s / 10.6s / 9.9s | 1.6s / 1.2s / 1.2s |
| Restored state | 62,861 / 84,809 / 75,469 seats | identical (same seats and offsets; 365,385 seats loaded in total) |
| Writer, all 6 partitions READY | ~40-60s | ~9s after process start |

Tests: unit specs for `writeSnapshot onlyPerformances`, a live partial-snapshot restore spec (a clean performance restored from its older row, a changed one from the newer row, replay offset = the newest write), and the topic configs asserted on the broker. The pre-existing mid-snapshot crash gap is fixed too (section 3.7).

### 3.7 Mid-snapshot crash gap

A snapshot is several rows produced one after another (one per performance, then the idempotency row), and restore resumed from the highest row offset. A crash in the middle left some performances rewritten at the newer offset N and the others only at an older one, so the latter lost the events in between and a held seat could be sold again.

Fix (no atomic write, compaction-safe): the idempotency row is written last and is the completion marker, so `readSnapshot().offset` is now that row's offset (the last complete snapshot) and `rowOffsets` carries each performance row's own offset. Restore replays from the marker and does not apply an event to a performance whose row (from an unfinished snapshot) is already accurate to that event's offset.

Test-first: a live spec crafts a complete snapshot, then an unfinished one that rewrote only one of two performances, and restarts a writer. With the old rule a seat that was held in the log was accepted again (`SeatsHeld`, an oversell); with the fix it is refused, the other held seat is refused, and a free seat is accepted. Plus a `readSnapshot` spec. seat-writer target: 14 / 14 uncached.

## 4. Chaos scenarios (`tools/scripts/src/chaos.ts`)

Fresh one-row performance, ~150 holds/s of distinct seats for 15s, one fault at t=5s, then assertions on state: every accepted (202) request is exactly one `SeatsHeld` in `events.v1`, no seat held twice, the Redis read model (gateway seat map) equals the held set.

| Scenario | Fault | Accepted | Held in log | Lost | Double-held | Read model | Result |
|---|---|---|---|---|---|---|---|
| `writer-kill` | SIGKILL of the seat-writer process group | 2,250 | 2,250 | 0 | 0 | converged | PASS |
| `kafka-restart` | `docker restart seatlock-kafka-1`, load keeps running | 2,250 | 2,250 | 0 | 0 | converged | PASS (0 request failures) |
| `projector-outage` | projector killed for the whole load, restarted after | 2,235 | 2,235 | 0 | 0 | converged | PASS |

The first `kafka-restart` pass (2,025 accepted) was discarded: a synchronous `docker restart` froze the script's own load loop, so no requests were sent during the outage. It was rewritten asynchronous and rerun.

## 5. Regression suites and the full check

| Check | Result |
|---|---|
| `@seatlock/domain` tests | 117 pass (adds apply/applyInPlace equivalence and purity, and a 3,000-step random walk where every decision from the incremental hold index equals the decision on a freshly rebuilt one; mutation-checked) |
| `@seatlock/messaging` tests | 10 files pass, incl. live `partitioned-command-consumer.integration.spec.ts` and the new commit-coalescing unit test |
| `@seatlock/seat-writer` tests | 9 / 9 pass uncached, incl. `kill-the-writer` (no lost command, no oversell across a real restart; SIGTERM leaves the group at once; the new gap-D case) |
| `NX_SKIP_NX_CACHE=true ./x check` | **green**, 13 affected projects, 41 tasks (+4 dependency tasks), 9m18s, uncached; includes the live messaging, seat-writer, projector and workflow suites |

Follow-up (after the projector fix): a later uncached `./x check` failed only in `@seatlock/seat-writer:test` with three timeouts (snapshot round-trip 15s limit, writer READY 30s limit, and the dependent SIGTERM case). Cause: the shared dev topics had grown with load-test history, `snapshots.v1` partition 0 was 527MB for ~63k live seats (compacted topic, but one never-rolled segment is never compacted; each snapshot carries the whole partition state), so `readSnapshot` took 14.4s / 10.6s / 9.9s for partitions 0 / 1 / 2 and the writer needed ~60s to restore six partitions. Fixed by running `snapshot-recovery` and `kill-the-writer` on run-scoped events + snapshots topics (`kill-the-writer` 185s -> 34s, 9/9 pass). The underlying issue was then fixed too (section 3.6).

## 6. Limitations and open items

- One run per scenario; no repeats, so run-to-run variance is unknown. Chaos verifier and oversell proof were not mutation-checked.
- Load generator, services and brokers share one machine, so absolute numbers understate a real deployment and the load generator competes for CPU.
- Writer ceiling after the fixes is ~490 holds/s sustained, well below the ~2000/s the gateway accepts; it keeps up only by draining a backlog.
- Writer restart cost was ~40-60s with the accumulated dev data; fixed in section 3.6 (~9s). A topic created before that change needs the one-off `kafka-configs` alter (see `messaging.md`).
- Projectors: resolved, see section 3.5. The Postgres group is still ~6x slower per event than the Redis group (one DB round trip per event), which is inherent; the projectors still log every projected event at info (jsonl files grew to 421MB and 878MB).
- `CancelPerformance` still scans the partition.
- Chaos does not cover Redis or Postgres restart or wipe (Redis runs without persistence, so a restart loses the read model until a consumer-group reset), RabbitMQ restart during expiry or a saga, network latency or partition, hold expiry during a run, or a second concurrent writer (no producer fencing). Only the Redis read model is asserted, not Postgres.
- Crash redelivery window is now ~200ms of handled commands (previously one); idempotency keys older than the 10k-entry LRU are still not deduplicated.

## 7. How to reproduce

```
export PATH=$HOME/.local/bin:$PATH     # k6
./x up --no-seed                       # all services; wait for the writer: curl localhost:3004/health shows all 6 partitions
tools/k6/run-oversell.sh 200           # oversell proof
# onsale needs the gateway started with WAITING_ROOM_ENABLED=true and ADMISSION_SECRET (>= 32 chars)
PERFORMANCE_ID=<id with seats A-1..A-200> ONSALE_VUS=200 k6 run tools/k6/onsale.js
tools/k6/run-lag.sh 2000 30            # sustained load; gateway gate must be OFF
pnpm exec tsx tools/scripts/src/chaos.ts writer-kill|kafka-restart|projector-outage
SEAT_PROFILE=stadium pnpm exec tsx tools/scripts/src/seed-performance.ts <id>
NX_SKIP_NX_CACHE=true ./x check        # stop native services first (ports 3002-3004 must be free)
```
