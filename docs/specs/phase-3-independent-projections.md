# Phase 3 — independent Redis/Postgres projections

## Problem Statement

`apps/projector` currently maintains two derived read models — Postgres (relational) and Redis
(hot-path seat map) — from a single Kafka consumer group (`seatlock.projector.seatmap`), driven by
one NestJS `@EventPattern` handler that writes to both stores in the same pass.

This violates `.claude/rules/messaging.md`'s hard rule: "Never share a consumer group between two
projections. Resetting one would break the other." In practice today, if the Redis projection ever
needs to be dropped and rebuilt (cache flushed, schema of the hash changed, a bug corrupted it),
the only way to replay events is to reset the *shared* group — which also replays into Postgres,
even though Postgres was fine. There is no way to rebuild one without touching the other, and
`architecture.md`'s invariant 1 ("any read model must be droppable and rebuildable from the event
log with no data loss") can't actually be exercised safely for either store in isolation.

Separately: `apps/projector` has **zero integration tests today**. Nothing proves, against a real
Kafka/Postgres/Redis stack, that it projects events correctly at all — this predates Phase 3 and
is being closed as part of this work since the seam being added is the natural place to also prove
baseline correctness.

## Solution

Split the single shared consumer group into two fully independent consumer groups, one per store,
each with its own committed offset:

- `seatlock.projector.seatmap-postgres` — writes only to Postgres.
- `seatlock.projector.seatmap-redis` — writes only to Redis.

Either can be reset and replayed from the beginning of `seatlock.events.v1` independently, with no
effect on the other. `./x lag` (no args) reports both.

## User Stories

1. As the developer, I want the Postgres and Redis projections to run as independent consumer
   groups, so that I can drop and rebuild one without disturbing the other.
2. As the developer, I want each projection to keep working exactly as it does today (same
   projected state, same idempotent upsert semantics) after the split, so that this is a pure
   infrastructure change with no behavior regression.
3. As the developer, I want `./x lag` to show me the health of both projections at a glance by
   default, so that I don't have to remember two group names or run the command twice.
4. As the developer, I want an automated test that actually proves independence (not just that the
   code compiles and each store still gets written), so that "rebuildable in isolation" is a
   verified property, not an assumption.
5. As the developer, I want the projector's basic event-to-read-model correctness proven by a real
   integration test for the first time, so that this long-standing gap is closed alongside the
   split rather than left for later.
6. As the developer, I want the split implemented without introducing a new deployable service, so
   that the project stays within its established 6-service / ~6GB RAM budget (`decisions.md` #6).
7. As the developer, I want the split implemented without relying on NestJS's `@EventPattern`
   multi-microservice binding, so that I don't hit the (verified) bug where Nest binds every
   `@EventPattern` handler in a module to every `connectMicroservice()` connection — which would
   have caused the Postgres group to also run the Redis-writing handler and vice versa, defeating
   the whole point of the split.

## Implementation Decisions

- **Topology**: one process (`apps/projector`), two independent Kafka consumer groups. No new
  service, no new Compose entry, no new port.
- **No Nest Kafka transport for this.** Verified against the installed `@nestjs/microservices`
  source (`nest-microservice.js`): `connectMicroservice()` binds *every* `@EventPattern` handler
  found in the module's DI container to *each* microservice connection, regardless of which
  connection's options it was registered under. Two `connectMicroservice()` calls with two
  controllers would silently cross-bind both handlers to both groups. `apps/projector` joins
  `apps/seat-writer` as the second exception to `messaging.md`'s "Nest transport for consumers"
  default — both now consume via `libs/messaging` directly for cases needing real per-group
  isolation. The existing `HealthController` stays on plain `NestFactory.create()` (HTTP only, no
  microservice, unaffected).
- **New shared consumer primitive**: `libs/messaging/src/lib/event-consumer.ts`, a
  general-purpose "subscribe, serialize processing per partition, commit after handler succeeds"
  loop — the same single-listener-concurrency fix `partitioned-command-consumer.ts` already proves
  necessary (`'data' events have no built-in backpressure; two messages on one partition can start
  concurrently unless chained`), but *without* that consumer's restore-before-assign/rebalance-gate
  machinery, which is single-writer-specific and not needed here (projections have no
  partition-local in-memory state to restore before serving). Options: `{ brokers, groupId, topic,
  onMessage }`. `partitioned-command-consumer.ts` itself is untouched — this is a new, smaller
  sibling, not a refactor of it.
- **Two handler modules** in `apps/projector`, each owning exactly one store, each instantiating
  its own `EventConsumer` with its own `groupId` in `main.ts`'s `bootstrap()`:
  - Postgres handler: `PerformanceSeeded` → `repo.upsertMany(...)`, `SeatsHeld` →
    `repo.markHeld(...)`. Same logic currently in `projection.controller.ts`, moved as-is.
  - Redis handler: `PerformanceSeeded` → `redis.hset(seatMapRedisKey(...), seedFields(...))`,
    `SeatsHeld` → `redis.hset(seatMapRedisKey(...), holdFields(...))`. Same logic, moved as-is.
  - Both ignore `PerformanceSeedRejected`/`SeatsHeldRejected` (no projection change), same as today.
  - Both reuse `decodeEvent` from `@seatlock/seat-map-codec` and the correlation/logging pattern
    already in `projection.controller.ts` — no behavior change, just split across two consumers.
- **Group naming**: `consumerGroup('projector', 'seatmap-postgres')` /
  `consumerGroup('projector', 'seatmap-redis')`, using the existing `libs/messaging` helper — no
  new naming convention introduced.
- **`./x lag` default**: `tools/scripts/src/lag.ts` changes from a single hardcoded default group
  to: no group argument → loop over both groups, print each block; an explicit group argument still
  targets just that one group (unchanged behavior when a group is passed).
- **Old shared group** (`seatlock.projector.seatmap`) is retired — nothing consumes it after this
  change lands. It is not deleted from Kafka (no action needed; an unconsumed group with a stale
  committed offset is harmless and self-explanatory).
- **"Rebuild from zero" mechanism for this phase**: use `AdminClient.deleteGroups([groupId], cb)`
  (already available in the `@confluentinc/kafka-javascript` types, exposed through
  `libs/messaging/src/lib/confluent-kafka.ts`) to remove a group's committed offsets entirely; on
  next connect, `auto.offset.reset: 'earliest'` (or equivalent) makes that consumer replay from the
  beginning. This proves the property without building the full `./x replay <group>` CLI tool,
  which stays out of scope for this phase (see below).

## Testing Decisions

- **Layer**: `testing.md` layer 2 (live-infra integration test), in a new
  `apps/projector/test/independent-projections.integration.spec.ts`.
- **Prior art**: `apps/seat-writer/test/kill-the-writer.spec.ts` — spawns the actual service binary
  (`pnpm nx serve @seatlock/projector`) as a real child process against live Compose infra, not an
  in-process mock, and waits on the real `/health` endpoint before proceeding. Reuse
  `apps/seat-writer/test/test-helpers.ts`'s `brokers()`/`testRunId()` pattern for isolation
  (duplicated locally per Nx tag boundaries, same as `consumer-lag.integration.spec.ts` already
  does — `type:infra`/test code can't import from an app's `test/` directory).
- **Isolation — refined during implementation**: the spec originally planned reusing the real
  `seatlock.events.v1` topic with a `testRunId()`-prefixed `performanceId` (matching
  `kill-the-writer.spec.ts`). Building it surfaced a better option: `main.ts` gained a
  `PROJECTOR_EVENTS_TOPIC` env override (mirroring the existing `KAFKA_BROKERS` override), so the
  test runs against a dedicated, empty, throwaway topic instead (`createTopic`/`deleteTopic`, new
  shared exports in `libs/messaging/src/lib/topic-admin.ts`, replacing what
  `consumer-lag.integration.spec.ts` used to duplicate inline). This is strictly better than the
  original plan: the real `seatlock.events.v1` topic already has hundreds of historical events
  (infinite retention), so a private consumer group with `auto.offset.reset: earliest` would have
  to replay all of them before reaching the test's own events (slow, and growing slower over the
  life of the project); a private topic is instant and immune to unrelated concurrent activity on
  the shared broker (observed directly this session: other parallel work on the same broker).
- **What's tested** (only external behavior — projected state in Postgres/Redis, never internal
  implementation details):
  1. Baseline correctness (closes the pre-existing gap): publish `PerformanceSeeded` then
     `SeatsHeld` for a fresh `performanceId`; assert both Postgres (`seatProjectionRepository`) and
     Redis (`seatMapRedisKey` hash) reach the correct final state.
  2. Independence: after (1) confirms both stores are correct, **crash** the projector (SIGKILL —
     the realistic failure mode; rebuild-from-zero has to survive an ungraceful death, not just a
     planned stop), delete only the `seatmap-postgres` group, restart, and assert: Postgres
     re-derives the same correct state (proves rebuild-from-zero works), **and** the Redis group's
     committed offset for the test's partition is byte-identical before/after (not just "the Redis
     values still look right" — a private topic makes offset equality a precise, deterministic
     proof that the group never re-ran, which a private topic also makes safe to rely on).
- **Not tested here**: partition-level concurrency (already covered for the single-writer path by
  existing seat-writer tests; projections don't have the single-writer's concurrency invariant to
  begin with, since every write is an idempotent upsert).

### Gotchas found only by actually running this (not caught by typecheck)

Documenting these here rather than rediscovering them next time this project spawns/kills a
service inside a test (same class of lesson as `messaging.md`'s existing gotchas section):

- **A SIGKILLed consumer's group briefly answers "group is not empty"** on `deleteGroups` — the
  broker only expires its membership after `session.timeout.ms` (librdkafka default: 45s). Fixed
  two ways: `EventConsumer` now sets an explicit `session.timeout.ms: 6000` (also a legitimate
  production improvement — faster dead-consumer detection), and `deleteConsumerGroup` retries for
  up to 15s instead of requiring the caller to guess when it's safe to call.
- **`nx run <project>:test` injects `NX_*` env vars that break a test which itself spawns
  `nx run <project>:serve`** — Nx's own recursive-task-invocation guard sees those inherited vars
  and refuses the nested `serve` call ("Recursive task invocation detected"), even though it's a
  genuinely separate process, not an actual recursive loop. Fixed by stripping `NX_*` keys from
  the child's env before spawning.
- **`pnpm nx serve <project>` is not a reliable process-tree root** — `pnpm` can hand off to `nx`
  without staying a stable parent, and `nx`'s own `serve` executor spawns a further nested node
  worker to run the built app. Signalling only the top-level spawned process can silently miss the
  actual running worker, leaving it orphaned (it keeps answering `/health` with stale env/config,
  corrupting the next test run's isolation). Fixed by invoking the `nx` binary directly
  (`node_modules/.bin/nx run <project>:serve`, not through `pnpm`) with `detached: true`, and
  killing the whole process group via the negative pid.

## Out of Scope

- `./x replay <group>` as a general-purpose CLI command — this phase proves rebuild-from-zero via
  a direct `AdminClient.deleteGroups` call in the test itself, not a reusable tool. Building that
  tool is a natural follow-up but not required for this spec's user stories.
- A dedicated "checkpoint" data structure or store — Kafka's own per-group committed offsets *are*
  the checkpoint mechanism `event-sourcing.md` already describes; no new abstraction is being
  introduced for this phase unless a later phase needs to checkpoint something Kafka's consumer
  offsets can't represent.
- The k6 oversell proof (Phase 2's one remaining gap) — unrelated, tracked separately in
  `roadmap.md`.
- Migrating `apps/seat-writer` or any other service onto the new `EventConsumer` helper — it is
  purpose-built for projector's use today; nothing else changes.
- Fixing the `@nestjs/microservices` version drift (both v11.2.3 and v12.0.1 present in
  `node_modules`) noticed while investigating the binding bug — flagged under Further Notes,
  not fixed here; it doesn't affect this change since projector is dropping Nest's Kafka transport
  entirely.

## Further Notes

- While verifying the `connectMicroservice()` binding behavior, found that this workspace has two
  different major/minor versions of `@nestjs/microservices` resolved in `node_modules/.pnpm`
  simultaneously (`11.2.3` and `12.0.1`), consistent with the version-drift gotcha already
  documented in `messaging.md`'s "Gotchas" section (item on pinning `@nestjs/microservices` to the
  exact `@nestjs/core` version). Worth a follow-up audit outside this branch's scope.
- This spec was produced interactively (mattpocock `grilling` skill) — every architectural
  decision above (topology, naming, `./x lag` default, and the Nest-transport-bypass finding) was
  confirmed with the user before being written down here, not decided unilaterally.
