# Handoff: Phase 9 follow-ups

Written 2026-11-24 for the next session. State at handoff: `master` = `origin/master` = `579c753`, working tree clean,
native services stopped (`./x down`), Compose infra (Kafka/Postgres/Redis/RabbitMQ) running. All 9 roadmap phases are done.
Last full run: `NX_SKIP_NX_CACHE=true pnpm nx run-many -t lint typecheck test --all` green, 19 projects, 6m35s.

Read first: `CLAUDE.md` (hard rules, STATE table), `docs/phase-9-test-report.md` (every measured number and why), the roadmap
"Phase 9" Results log in `.claude/rules/roadmap.md`. This file only lists what is still open.

## 0. How to work in this repo (lessons that cost time this session)

- **Stop the native services before any live test run**: `./x down`, then `NX_SKIP_NX_CACHE=true ./x check` (affected projects only; for
  everything use `NX_SKIP_NX_CACHE=true pnpm nx run-many -t lint typecheck test --all`). Nx caches live targets, a cache hit proves nothing.
  `./x check` only runs projects affected vs `master`, so right after a push it may run just one project.
- **Bring the stack up** with `./x up --no-seed` (idempotent). The seat-writer needs ~10s to restore on the compacted snapshots topic now
  (it was 40-60s before the compaction fix). Check `curl localhost:3004/health` shows `readyPartitions` 0..5.
- **A service killed by `nx serve` can stay dead silently**: after the projector hit `JavaScript heap out of memory` the Nx wrapper printed
  "waiting for changes to restart" and `./x up` then hung 180s on "NOT listening". Find the stale wrapper with `ps -eo pid,pgid,args | rg "<service>:serve"`
  and kill its process group, then `./x up`.
- **Never `pkill -f "<pattern>"` with a pattern that is also in your own command line** (it killed the shell twice), and `/bin/sh` is dash here
  (`kill -- -pgid` fails): use `bash` and `ps -o pgid= -p <pid>` then `kill -9 -- -<pgid>`.
- **k6** v2.4.0 is at `~/.local/bin/k6` (`export PATH=$HOME/.local/bin:$PATH`). The gateway's waiting-room gate must be OFF for `lag.js`/chaos and ON for `onsale.js`.
- **Do not wait for `./x lag` to reach 0** after load runs: a leftover backlog can take hours. Compare processed events (log line counts) with committed lag instead.
- **Existing Kafka topics keep their old config** (`ensureTopics` is create-only). Change one with
  `docker run --rm --network host apache/kafka:4.1.1 /opt/kafka/bin/kafka-configs.sh --bootstrap-server localhost:19092 --alter --entity-type topics --entity-name <topic> --add-config k=v`.
- **Debug librdkafka** by temporarily adding `debug: 'cgrp,consumer,protocol'` and `event_cb: true` plus `consumer.on('event.log', ...)` (that is how the commit-flood root cause was found). Remove it afterwards.
- The seat-writer specs use run-scoped events/snapshots topics (`runTopics()` in `apps/seat-writer/test/test-helpers.ts`); the commands topic is shared, so your own writer on :3004 must be stopped.
- User preferences seen this session: very concise answers; wants measured numbers, not adjectives; asked for a commit and push as separate explicit steps (do not push unasked); commits are conventional, scoped, end with `Co-Authored-By: Claude Sonnet 5.5 <noreply@anthropic.com>`; project rule "never claim verified without running it".

## 1. Open issues, in suggested order

### 1.1 `EventConsumer` keeps handling a partition after a rebalance revokes it (low severity, projections only)
- **Where**: `libs/messaging/src/lib/event-consumer.ts` (`pump()`); no `rebalance_cb`, no ownership check.
- **Failure**: member A has fetched e90..e100 of partition p, a rebalance gives p to B (starts at the committed offset, up to 200ms behind), A keeps
  handling e95..e100 while B handles e90 onward, so A's older write for a key can land after B's newer one. Read-model row stays stale until that key's
  next event or a rebuild. Seat state is untouched (projections never write it). Found by the concurrency-auditor, not reproduced.
- **Not a regression**: the old flowing-mode consumer had the same hole with a bigger window. Postgres `markHeld`/`markAvailable`/... and Redis `HSET` are unconditional, so nothing neutralises it.
- **Fix**: `rebalance_cb` that clears a `serving` flag synchronously on revoke and skips remaining messages of the batch, exactly like `PartitionedCommandConsumer`
  (flush `OffsetCommitter` before `unassign`). Keep eager `range` semantics; do not switch to cooperative-sticky.
- **Verify**: extend the faked-librdkafka `libs/messaging/src/lib/event-consumer.spec.ts` (revoke mid-batch: later messages not handled, not committed); live: `apps/projector/test/independent-projections.integration.spec.ts`.

### 1.2 Projectors log every projected event at info
- **Evidence**: `logs/projector-redis.jsonl` reached 878MB and `projector-postgres.jsonl` 421MB; conventions.md says never log at `info` in a hot loop.
- **Where**: `apps/projector/src/app/{redis,postgres}-projection.ts` (`log.info(... 'projected (redis|postgres)')`), probably also orders/waiting-room/gate projections.
- **Fix**: log at `debug`, or only on errors / every N events; keep the correlation fields. Note `./x lag` docs and any test that greps these lines (rg for `projected (`; the Phase 9 measurement commands used them as a processed-count proxy, so replace that proxy with a real counter or committed offsets first).
- **Verify**: rerun a burst, compare file growth and projector throughput before/after (baseline: Redis group ~5-6k events/s, Postgres ~1k events/s).

### 1.3 Chaos coverage gaps (`tools/scripts/src/chaos.ts`)
Currently `writer-kill`, `kafka-restart`, `projector-outage`, one run each. Add, each asserting state (events.v1 truth + read models + lag), never logs:
- **Redis restart/wipe** (Redis runs `appendonly no`, a restart loses the read model; the projector will NOT refill it without a consumer-group reset). Decide the expected behaviour and either automate the rebuild (`AdminClient.deleteGroups` + restart, see `apps/projector/test/independent-projections.integration.spec.ts`) or document it. Implementing the unbuilt `./x replay <group>` is the natural home.
- **Postgres restart**, **RabbitMQ restart during hold expiry or a saga** (hold TTL expiry is not exercised by any run: runs end inside the 300s TTL; use `HOLD_TTL_SECONDS` small on the gateway).
- Assert the **Postgres** read model too (only Redis is asserted today).
- Repeat each scenario several times and **mutation-check the verifier** (e.g. make the writer drop a command and see `lostAccepted` flag it). Measure broker downtime in `kafka-restart`.
- Latency/partition injection was dropped by decision #22 (no Toxiproxy); do not add it without asking.

### 1.4 Writer ceiling ~490 holds/s vs ~1960/s accepted by the gateway
- **Evidence**: sustained 2000/s offered, 30s: writer only catches up by draining a backlog afterwards (107s). Per command: one awaited produce (1.23ms with `linger.ms=0`), a coalesced commit, an info log line.
- **Ideas (measure first)**: profile with `node --cpu-prof` on the writer under `tools/k6/run-lag.sh 2000 30`; the per-command `log.info('command processed')` is suspicious (same hot-loop rule as 1.2); batching the awaited produces of several commands into one await then applying, then committing, would raise the ceiling but changes the commit-after-produce reasoning in `writer.service.ts` (get the concurrency-auditor to review it).
- **Target to state in the roadmap**: a number, e.g. sustained commands/s at stadium scale with the writer caught up in real time.

### 1.5 `CancelPerformance` still scans the whole partition
- `libs/domain/src/lib/seat-map/seat-map.aggregate.ts` `decide(CancelPerformance)` uses `Object.entries(state).filter(prefix)`: O(seats in partition). Rare, but a 50k-seat cancel on a 300k-seat partition costs ~tens of ms. Fix with a per-performance key index next to the existing `holdIndexes` WeakMap (same maintenance pattern, same equivalence-walk spec style in `seat-map.aggregate.spec.ts`).
- Related latent items from the first audit (no failing sequence today): a duplicate `PerformanceSeeded` from a zombie second writer would leave a stale hold-index entry (state unaffected, `apply` guards on holdId); `seatsOfHold` does not re-check `seat.holdId` (the status filter hides it for Confirm; for ExpireHold `apply` guards).

### 1.6 Postgres projection is ~6x slower per event than Redis (inherent, optional)
- ~1k events/s vs ~5-6k: one TypeORM `UPDATE ... WHERE seatId IN (...)` round trip per event. Not a bug. If it matters: batch consecutive events of one batch into one statement (needs care to keep per-partition order and the idempotent upsert semantics). Do this only with a measured need.

### 1.7 Smaller items
- **Silent service death** (see section 0): `./x up` should detect a stale Nx wrapper or a dead service, e.g. a `./x health` command; `./x up/down/trace/logs/topics/replay` are documented but only `map/task/find/callers/body/check/lag/dlq` exist.
- **Idempotency LRU** is 10k keys per partition and rebuilt on restore from the marker's keys plus replayed outcomes; a key older than that window is not deduplicated. Crash redelivery window is now ~200ms of handled commands (coalesced commits).
- **Snapshot size** still scales with performance size every >=30s (rows are whole performances, ~3MB for 60k seats, only changed performances are written). Delta snapshots would be the next step; only worth it if restore/replay shows up in a measurement again.
- **Mid-snapshot crash fix is only tested with hand-built snapshot data**, not by killing a real writer at the exact write; a fault-injection hook (kill after N rows) in a test build would cover it.
- Minor oddities from the audit (no wrong state): the first command after a restore that emits no events can write marker -1 (`writer.service.ts` `lastEventOffset` fallback); `kafka-producer.ts` maps a null delivery offset to -1.
- The k6 results are single runs on one shared machine; add repeats and report spread before quoting them anywhere.
- Pre-existing Phase 5-8 gaps listed in `CLAUDE.md` STATE "Gaps" are untouched (no producer fencing, saga/waiting-room restore replay from 0, unauthenticated telemetry/gate routes, etc.).

## 2. Definition of done for any item above
1. Test first when it is a bug (see `.claude/rules/testing.md`: assert on state, never on logs; no sleeps, poll with a timeout).
2. `NX_SKIP_NX_CACHE=true ./x check` green with services stopped; for changes touching the writer, consumers or domain also run the `concurrency-auditor` agent and say plainly what it did not check.
3. Update the roadmap Results log, `docs/phase-9-test-report.md`, the matching `.claude/rules/*.md`, and the `CLAUDE.md` STATE "Next" line.
4. Commit in logical conventional commits; push only when the user asks.

## 3. Where things are
- Load/chaos tooling: `tools/k6/{oversell,onsale,lag}.js`, `tools/k6/run-{oversell,lag}.sh`, `tools/scripts/src/{tally-events,chaos,seed-performance}.ts` (`SEAT_PROFILE=theatre|arena|stadium`).
- Writer: `apps/seat-writer/src/app/{writer.service,snapshot-store}.ts`; domain: `libs/domain/src/lib/seat-map/seat-map.aggregate.ts` (`applyInPlace`, hold index).
- Consumers: `libs/messaging/src/lib/{partitioned-command-consumer,event-consumer,offset-committer}.ts`; topic config: `libs/messaging/src/lib/ensure-topics.ts` (`SNAPSHOT_TOPIC_CONFIG`).
- Projection: `apps/projector/src/app/*-projection.ts`, `libs/persistence/src/lib/seat-projection.repository.ts` (chunked by 5000).
