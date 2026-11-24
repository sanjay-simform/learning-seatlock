# Roadmap

Thin vertical slice first, then one topic per phase. Each phase: written plan → user approval →
build → verify → update `CLAUDE.md` § STATE. **Never start a phase without approval.**

| # | Phase | Delivers | Concepts | Status |
|---|---|---|---|---|
| 1 | Thin slice | Hold a seat, watch it grey out in another browser tab | Nx, protobuf, Kafka command log, naive single-writer, one projection, Socket.io + Redis adapter | **done, verified** |
| 2 | Write hardening | Snapshots + recovery | compacted topic, restore-on-assignment, replay, idempotency keys, oversell proof under k6, kill-the-writer | **done except k6 oversell proof** (k6 unavailable in this environment) |
| 3 | Read side | Multiple projections | checkpoints, rebuild-from-zero, Redis vs Postgres projections, lag measurement | **done** — lag measurement, independent Postgres/Redis consumer groups, proven rebuild-from-zero. `./x replay <group>` convenience CLI deferred (not blocking) |
| 4 | Work queues | Notifications + expiry | RabbitMQ topology, DLX, delayed exchange, retry backoff, notification drivers | **done — e2e + full-stack smoke passing** (`./x check` green, 31 tasks) — `WorkQueue` (topology/retry/DLQ), `workflow` service, hold TTL + `ExpireHold`, `./x dlq`; e2e expiry test passing |
| 5 | Saga | Payments + refunds | hand-rolled event-sourced orchestrator, mock PSP with failures/dupes, compensation, mass refund | **done — e2e passing** (`./x check` green, 35 tasks; saga e2e 11 scenarios, 3 consecutive passes ~140s) — pure checkout machine, saga host in `workflow`, mock PSP, `ConfirmReservation`/`CancelPerformance`, orders API + order read model |
| 6 | Waiting room | Admission control | tokens, live queue position, rate limiting, backpressure, fairness | **done — e2e passing** (`./x check` green, 39 tasks uncached; waiting-room e2e 4 scenarios, 3 consecutive uncached passes ~53s) — pure waiting-room machine, `WaitingRoomHost` in `workflow`, `wr:*` projection, queue routes + HMAC admission token gate, realtime push; k6 `onsale.js` written, not run |
| 7 | Telemetry (Go) | Firehose + bot detection | franz-go, windowed aggregation, Postgres rollups, gRPC query API, Go vs Node benchmark | **done** (`./x check` green, uncached, 16 projects, 11m1s via `NX_SKIP_NX_CACHE=true`, 42 tasks) — `apps/telemetry` (ingest -> `seatlock.telemetry.v1` -> event-time windows -> Postgres rollups + bot scores, checkpoint in the same tx, no consumer group), gRPC `TelemetryQuery`, api-gateway `GET /api/sessions/:sessionId/bot-score`, Go loadgen vs Node baseline (see Results log); k6 `firehose.js` replaced by the loadgen |
| 8 | Gate scanning | Offline-tolerant scanners | edge dedup, partition tolerance, reconciliation | **done, `./x check` green** (uncached, 19 projects, 52 tasks, 6m02s; saga/expiry e2e moved to run-scoped events topics) — ticket credential (Ed25519), `OrderConfirmed.seatIds`, `scans.v1`, pure commutative gate fold run as the `gate-redis` projection, offline `libs/gate-scanner`, api-gateway gate routes behind `GATES_ENABLED`, gate-sim; gate e2e 7 scenarios |
| 9 | Scale + chaos | Proof | k6 profiles, failure injection, benchmark write-ups | **done, `./x check` green** (uncached, 13 affected projects, 41 tasks, 9m18s) — k6 v2.4.0 installed; oversell + onsale + sustained-load runs; seat profiles; writer ~9x faster (in-place apply, hold index, linger 0, coalesced commits); stadium seed/projection fixed; gap D fixed; chaos script (3 scenarios). Measurements: Results log, Phase 9 |

## Phase 1 — approved scope

**In:** Nx workspace (`@seatlock/*`), Compose `infra` profile, protobuf contracts + Buf,
`libs/contracts` + `libs/domain` + `libs/messaging` + `libs/logging`, and:
`api-gateway` (REST: list events, seat map, POST hold) · `seat-writer` (Confluent client, manual
offsets, in-memory state, **replay from 0 on start**) · `projector` (seat map → Redis + Postgres) ·
`realtime-gateway` (Socket.io + Redis adapter) · `web` (Next.js seat map).
Plus: `.claude/` context layer, Nx tags, `./x` CLI, `git init`.

**Deliberately out:** snapshots, hold expiry, payments, auth, waiting room, RabbitMQ, Go service,
gate scanning. Do not add them early — each is a later phase's lesson.

**Verify:** `./x up infra` → serve → two browser tabs → hold `A-12` in one → greys out in the other
within ~100ms. Plus an aggregate spec (given `SeatsHeld`, when `HoldSeats` same seat → rejected)
and `./x trace <id>` showing the full hop chain.

## Phase 1 — closing notes

Built in one pass, then verified in small run-and-verify slices after a mid-build correction
(see `.claude/rules/decisions.md`'s addendum). Every slice was proven against the real stack
(Docker Compose infra, real Kafka round-trips, a real browser) — nothing here is asserted from
reading code alone.

Bugs found only by running the system (none were caught by typecheck/lint/unit tests):
1. Native `.node` binding broken under webpack bundling (wrong `module_root` resolution).
2. Oversell prevention broken under real concurrency — an unawaited async handler let two
   messages on the same partition process concurrently. The domain aggregate was always correct;
   this was a consumer-level race. Fixed with a serializing promise chain.
3. Cross-client Kafka partitioning mismatch — kafkajs and librdkafka do not hash the same key to
   the same partition, even with "compatible" options on both sides (verified empirically after
   two wrong guesses). Fixed by owning partitioning ourselves (`partitionForKey`), never trusting
   a library's built-in partitioner for cross-client consistency.
4. Nest's Kafka transport silently `.toString()`s binary payloads unless `keepBinary: true`.
5. TypeORM's dynamic driver loading and `@confluentinc/kafka-javascript`'s CJS export shape both
   break under webpack bundling; both need explicit `externals` entries per app.
6. Several `@nestjs/*` packages were installed unpinned and drifted to an incompatible major
   version relative to `@nestjs/core`.

All six are documented in `.claude/rules/messaging.md`'s gotchas section so they aren't
rediscovered per service in later phases.

## Phase 3 — closing notes

Built via a written spec (`docs/specs/phase-3-independent-projections.md`), interactively —
every architectural decision was confirmed with the user before being implemented, not decided
unilaterally. Verified against the real stack: live-Kafka integration test
(`apps/projector/test/independent-projections.integration.spec.ts`), the projector's first-ever.

Findings only surfaced by actually running this (none caught by typecheck):
1. NestJS's `connectMicroservice()` binds every `@EventPattern` handler in a module to *every*
   microservice connection — verified by reading `@nestjs/microservices`' own source before
   building anything, not assumed. Two Kafka connections with two controllers would have
   cross-bound both handlers to both consumer groups, silently defeating the whole point of
   splitting them. `apps/projector` now consumes via a new `EventConsumer` primitive in
   `libs/messaging` directly, joining `apps/seat-writer` as the second exception to Nest's Kafka
   transport.
2. A SIGKILLed consumer's group answers `deleteGroups` with "group is not empty" until its
   `session.timeout.ms` elapses (librdkafka default 45s) — fixed with a short explicit session
   timeout plus a retrying `deleteConsumerGroup`.
3. Spawning a real service inside a test has two more gotchas beyond what `kill-the-writer.spec.ts`
   already established — see `.claude/rules/testing.md`'s new "Spawning a real service inside a
   test" section (Nx's recursive-task-invocation guard, and `pnpm` not being a reliable
   process-tree root).

## Phase 4 — closing notes

Spec: `docs/superpowers/specs/2026-11-18-phase4-work-queues-design.md` (incl. deviations).

Findings only surfaced by actually running this (none caught by typecheck):
1. The delayed-message exchange with `x-delayed-type: topic` routes nothing on RabbitMQ 4.2.9 +
   plugin 4.2.0 (`NO_ROUTE`); fixed by `direct`.
2. `libs/contracts/src/index.ts` never exported `work_pb`, so the new work-queue messages were
   unreachable from other libs.
3. The events topic had no infinite retention, so dev events were being silently deleted. Fixed in
   `ensureTopics` (events `-1`, commands explicit 7d); existing topics were reset with user approval.
4. `replayPartitionToEnd` hung when asked to replay below the log-start offset; now rejects loudly.
5. `./x dlq` verified against the real broker: dead letter listed (`retries=3 reason=rejected`),
   `requeue notify.email` -> `requeued 1`, then empty.
6. `kill-the-writer.spec.ts` had a pre-existing test-design bug (not a Phase 4 regression): it
   SIGKILLed only the `pnpm` wrapper, so the writer survived, and it passed only when another writer
   was already warm. Fixed in the spec (process-group kill, port-free assert, poll READY + drain).
7. Full-stack smoke PASSED: hold -> Redis `HELD` in ~140ms -> workflow sent `HOLD_EXPIRED` at
   T0+6.07s -> Redis and Postgres `AVAILABLE` -> re-hold accepted; DLQ 0; workflow group lag 0.
   NOT checked: browser-tab grey-out, realtime-gateway fan-out.
8. Final fix wave: `x-last-error` on retries and dead letters, WorkQueue handlers in correlation
   context, `./x dlq` shows real depth (re-verified on the real broker: depth 1 +
   `lastError="..."`, `requeue notify.email` -> `requeued 1`), workflow warns on `NOT_YET_EXPIRED`.

FIXED after closing (wait-fix pass, measured on this machine):
- seat-writer took ~45s to become READY after SIGKILL (librdkafka default 45s session) and a
  SIGTERM left its member in the group just as long (no shutdown hooks). Now 6s session + 2s
  heartbeat, Nest shutdown hooks in seat-writer and realtime-gateway (exit 0, LeaveGroup, revoke
  snapshot): READY after SIGKILL 45.4s -> 5.9s, after SIGTERM 44.3s -> 8.1s (group empty <0.1s
  after exit); `kill-the-writer` 71s -> 20s. Proven by `kill-the-writer.spec.ts` (30s READY
  allowance + SIGTERM case) and `partitioned-command-consumer.integration.spec.ts` (restore 2.5x
  the session: no eviction).
- `replayPartitionToEnd` hung (disconnect never called back) when the partition was being appended
  to. Now batch `consume(n)` bounded by the captured watermark; live-append spec (40 calls).

OPEN, parked (not fixed):
- A rejected restore is an unhandled rejection visible on stderr only.
- `ensureTopics` cannot alter existing topics (client has no `alterConfigs`).
- `EventConsumer.stop()` does not drain in-flight handlers.
- The Phase 2 k6 oversell proof is still not run.
- **(A) Hold stuck forever** if `ExpireHold` is rejected `NOT_YET_EXPIRED` (workflow arms the timer and
  stamps `ExpireHold.nowMs` from the same clock, so api-gateway/workflow skew cancels out; realistic
  triggers are the workflow host clock stepping backwards between arming and firing, the timer
  consumed by another workflow instance whose clock is behind, or early broker delivery) or its produce exhausts retries into the DLQ (likewise, if the Phase 5 `payment.timeout` -> `saga-commands.v1` produce dead-letters, an order stays `PENDING_PAYMENT` until the next saga restore re-arms the timer). The DLQ half
  is recoverable via `./x dlq requeue hold.expire`; the rejection half is not (only visible as a
  workflow `warn` log). Cheap fix exists — in the expire handler, if `Date.now() <
  timer.expiresAtMs`, republish the timer delayed by the remainder + margin instead of sending
  `ExpireHold` — but it changes the user-approved no-re-arm design. Awaiting the user's decision.
  Because skew cancels, the guard only helps the clock-step/other-instance/early-fire cases, so its
  value is modest.
- **(B) FIXED in Phase 5 (server-minted scoped `holdId`; residual: a retry with the same `Idempotency-Key` after expiry is still dropped by the writer's cache — see `apps/api-gateway/CLAUDE.md`).** Was: `holdId` doubles as the idempotency key** (Phase 2 design): a retry of the same `holdId`
  after expiry is silently dropped by the idempotency cache, or accepted after a restore from an
  older snapshot (cache not rebuilt from replayed `SeatsHeld`) — inconsistent. The web client mints
  `web-${Date.now()}` ids, so two users in the same millisecond collide. Needs a design decision
  (separate client idempotency key vs server-minted `holdId`); natural time: Phase 5.
- **(C) FIXED in Phase 5 (`ParseSafeIdPipe` rejects `::` ids on every route param).** Was: `${performanceId}::` prefix scan in `decide(ExpireHold)` can match another performance's
  seats when ids contain `::` (unvalidated route param; pre-existing `seatKey` ambiguity) —
  validate `performanceId`.
- **(D) FIXED in Phase 9 (restore rebuilds idempotency keys from the replayed `SeatsHeld`/`SeatsHeldRejected`; spec `kill-the-writer.spec.ts`).** Was: crash-redelivery can recreate an expired hold (duplicate `SeatsHeld`/`HoldExpired` events
  and notifications). Related pre-existing path: restore doesn't rebuild idempotency keys from
  replayed `SeatsHeld`, so a second buyer can be told `SEAT_NOT_AVAILABLE` while actually holding
  the seat.

## Phase 5 — closing notes

Spec: `docs/superpowers/specs/2026-11-18-phase5-saga-design.md`; plan: `docs/superpowers/plans/2026-11-18-phase5-saga.md`.
Built task-by-task with an independent review after each; most findings below came from review or from
running the real stack, not from typecheck.

Verified: saga e2e (`apps/workflow/test/saga.e2e.spec.ts`, real seat-writer + projector + workflow) 11 scenarios
(ok, decline, flaky, timeout, lost, slow, dup, workflow SIGKILL mid-order, 20-order mass refund, stuck refund + DLQ requeue,
final DLQ check) passed on 3 consecutive runs, ~140s each (stuck-refund scenario ~37.7s: retries 1s+5s+30s). `./x check` green, 35 tasks.

Findings (review or running; none by typecheck):
1. A `RefundResult` was not tied to the refund it answered, so a late result of one refund could conclude another and leak a charge.
   Fixed: refundId = `${orderId}:refund:${reason}`, results carry `reason`, the saga ignores a non-matching one.
2. Late payment after "not charged": a `SUCCEEDED` charge arriving after the order concluded FAILED/PAYMENT_FAILED/refund-for-unknown must emit
   `PaymentSucceeded` + `RefundRequested(LATE_PAYMENT)` — never leak a charge. The mock PSP never caches a `NOT_CHARGED` refund answer, so a later charge + refund still refunds.
3. A multi-fact decision was not atomic: a crash between facts stranded or mis-completed an order and a restart did not repair it.
   Kafka transactions were the first choice but fail on the Compose broker (advertised listener `localhost:19092` unreachable from inside the container -> `NOT_ENOUGH_REPLICAS` on every transactional produce; spike in task-7 report). Shipped: decision-group headers, restore folds only complete groups.
4. `PartitionedCommandConsumer` (made multi-topic) had four single-writer holes caught in review: stale `assign` after a revoke during restore (double owner), queued messages running after revoke, no backpressure on the pump, no partition-count guard. All fixed with unit + live specs (mutation-checked). A first fix stamped batches with a generation and dropped valid in-flight batches (found live, 2 of 3 runs).
5. The first holdId design used the raw `Idempotency-Key` header as the wire idempotency key: collides across clients and performances. Now the wire key is always the scoped holdId.
6. Mock PSP counters never incremented, so "exactly once" e2e assertions were vacuous; the scenario-8 per-process ledger could not see a double charge across a restart. Now real request/execution counters, and exactly-once is asserted on saga facts replayed from the run topic.
7. `REFUND_STUCK` ignored a matching successful refund after DLQ requeue (money refunded, read model still stuck). Fixed in the domain: a matching `SUCCEEDED` refund resolves `REFUND_STUCK` -> `REFUNDED`; `REFUND_STUCK` stays terminal only for the `StartCheckout` gate.
8. Two spawning specs in one vitest project ran concurrently on fixed ports (`fileParallelism: false` now). `workflow/test/` was not typechecked (`tsconfig.spec.json` now).
9. Refund dead-letter -> `RefundGaveUp` failed silently if the hook threw; the `onDeadLetter` hook is retried 3x.
10. Final review (a reproduction found it): a stuck `PAYMENT_UNKNOWN` refund whose requeued delivery answered `NOT_CHARGED` stayed `REFUND_STUCK`, so a charge landing afterwards was swallowed — charged, nothing owed. Fixed in the domain: that `NOT_CHARGED` concludes `OrderFailed(NOT_CHARGED)` from `REFUND_STUCK` too, and the late `SUCCEEDED` then refunds as `LATE_PAYMENT`. The final re-review found the reverse arrival order still leaked (late `SUCCEEDED` first was ignored in `REFUND_STUCK`, then `NOT_CHARGED` concluded FAILED); fixed: that `SUCCEEDED` resumes the stuck refund (back to REFUNDING, charge observed).
11. Other final-review fixes: `RefundGaveUp` now carries the dead-lettered refund's `reason` and only marks that refund stuck (a stale PAYMENT_UNKNOWN dead letter could strand a LATE_PAYMENT refund); `HoldConfirmRejected` always decodes (unknown reason -> `HOLD_NOT_FOUND`) so a PAID order is always refunded; holdId (the checkout capability) is no longer exposed by the seatmap REST response or realtime snapshot/deltas. Rollout order / rollback rule: `messaging.md` gotchas.

OPEN, parked (not fixed):
- No producer fencing on `saga.v1` (Kafka transactions blocked by the Compose listener; fix = inter-broker listener + `transactional.id`). A zombie owner (e.g. evicted after `max.poll.interval.ms` 300s mid-handler) can still append; restore discards interleaved broken groups but two writers can still both decide. Same class as seat-writer.
- Saga restore replays `saga.v1` from 0 with no snapshots; a revoke waits for the restore, so it must stay well under the ~300s rebalance timeout.
- `serving` in `PartitionedCommandConsumer` is one global flag, not per partition (stale-batch gap judged practically unreachable).
- An unknown future saga fact type is skipped before the decision-group header check (downgrade hazard).
- e2e leaves ~11 performances per run in `events.v1` (infinite retention; catch-up in setup grew 16s -> 34s over the session's runs) and uncleaned Redis/Postgres rows.
- Web has no checkout UI; cancel has no admin auth; no HTTP-level test of `ValidationPipe` wiring.
- Client-chosen `amountCents` is never checked against a price (no price catalog yet, only `priceTierId`).
- `paymentToken` is stored in `saga.v1` (`CheckoutStarted`): fine for mock tokens; a real PSP needs a token reference instead.
- A charge landing after the refund answered `NOT_CHARGED`, whose `PaymentResult` is never delivered, leaves the order FAILED with the money taken. Unfixable inside the saga (no input reveals the charge); needs PSP-side reconciliation / a status query. The mock cannot produce it (`tok_lost` charges before the timeouts).
- A stuck-refund resume reuses the `PAYMENT_UNKNOWN` refundId. A real PSP caching responses by idempotency key could replay an earlier `NOT_CHARGED`, leaving the order REFUNDING until restart (the mock never caches `NOT_CHARGED`). Before a real PSP: emit `RefundRequested(LATE_PAYMENT)` (fresh refundId) from the stuck branch, or key refunds per attempt.
- Phase 4's (A), (D), restore-rejection, `ensureTopics`, `EventConsumer.stop()` and the Phase 2 k6 proof are unchanged.

## Phase 6 — closing notes

Spec: `docs/superpowers/specs/2026-11-20-phase6-waiting-room-design.md`; plan: `docs/superpowers/plans/2026-11-20-phase6-waiting-room.md`.
Built task-by-task with an independent review after each.

Verified: `./x check` green, 39 tasks (lint + typecheck + test, 15 projects, `NX_SKIP_NX_CACHE=true`, 8m17s). Waiting-room e2e
(`apps/workflow/test/waiting-room.e2e.spec.ts`, real workflow + projector, run-scoped topics): FIFO + backpressure, admission expiry,
workflow SIGKILL mid-queue (duplicate join rejected after restore), frozen read model + projection rebuild from zero; 3 consecutive uncached
passes 52.6/53.0/52.8s. Full workflow target (saga e2e included) 76 tests pass. `buf lint` clean; `buf breaking` clean vs master.

Findings (review or running; none by typecheck):
1. Review: `apply` revived/overwrote terminal tickets (a duplicate `TicketAdmitted` after LEFT/EXPIRED, a LEFT over EXPIRED). Fixed: terminal-state guards, set-not-accumulate.
2. Nx caches the live test targets: a plain re-run of an unchanged `pnpm nx test workflow` replays cached output and proves nothing (runs 2-3 of the first e2e attempt were cache hits). Use `--skip-nx-cache` / `NX_SKIP_NX_CACHE=true`.
3. `buf breaking --against '../.git#branch=master'` run from `proto/` fails ("imported file does not exist"): the repo's proto root is the `proto/` subdir, so the ref needs `,subdir=proto`. (`main` does not exist locally; `./x check` falls back to master.)
4. Tick `nowMs` is stamped when the tick is sent, not when handled: a tick left in the commands topic across a workflow restart admitted tickets with already-lapsed `admittedUntilMs` (users admitted but instantly expired; capacity and FIFO unaffected). Fixed in the final review wave: the host uses `max(tick.nowMs, Date.now())` (domain stays pure; host unit spec with fake timers).
5. Pairs preflight: an e2e criterion importing api-gateway code (apps never import apps) -> the e2e asserts Redis `wr:ticket` ADMITTED instead; the token is covered by api-gateway unit specs.
6. The e2e projector joins the shared seatmap-postgres/seatmap-redis/orders-redis groups (pre-existing saga e2e pattern; port-3002 guard): a SIGKILLed test projector lingers ~6s in them if a live projector runs.
7. Final whole-branch review: `apply` copied the whole ticket map per fact, so a fold was O(N^2) (measured 5k tickets 2.9s, 20k 55s; a 50k burst could not restore within the ~300s rebalance timeout). Fixed by in-place mutation of the host-owned queue (20k-fact fold now ~13ms; contract documented in the aggregate and `event-sourcing.md`).
8. realtime-gateway started before workflow would let the broker auto-create `seatlock.waiting-room.v1` (or events.v1) with defaults (1 partition, 7d). Fixed: realtime-gateway calls `ensureTopics` before connecting its consumer (its webpack config already externalised `@confluentinc/kafka-javascript`; build verified).
9. The projector logged `ticketId` (a bearer capability: it fetches the admission token) per fact; now logs `performanceId`. No other waiting-room log/error line prints a ticketId.

OPEN, parked (not fixed):
- No producer fencing on `waiting-room.v1`; restore replays from 0, no snapshots.
- No per-IP/user rate limits; token not bound to a client and valid until `untilMs` after LEFT/EXPIRED; admitted-idle users hold a slot until TTL.
- Terminal tickets kept forever in host state and Redis (memory grows per ticket, a tick is O(tickets of that performance), no TTL on terminal hashes).
- k6 `onsale.js` not run; no app-boot/HTTP test for the new gateway DI/routes; realtime-gateway has no live socket test and `fromBeginning` replays the topic on group reset.
- Minors: no numeric range guards in the codec decode; Lua `rank[cur]` throws on an unknown status; `verify` accepts leading zeros / 16-digit `untilMs`; GET returns `admittedUntilMs` for LEFT/EXPIRED.
- Earlier phases' items unchanged.

## Phase 7 — closing notes

Spec: `docs/superpowers/specs/2026-11-20-phase7-telemetry-design.md`; plan: `docs/superpowers/plans/2026-11-20-phase7-telemetry.md`.
Built task-by-task with an independent review after each. Assistant calls made after the user said "go ahead" (no per-decision questions): see decisions.md #37.

Verified: `./x check` green, uncached, 16 projects, 11m1s via `NX_SKIP_NX_CACHE=true` (42 tasks). Go live integration specs (`apps/telemetry/test`, `internal/store`): rollups vs known stream, restart mid-stream (no double count / no partial overwrite),
rebuild from the log identical, resume below log start fails loudly, duplicate record counted once, idle flush, checkpoint advances past late/unknown records, atomic flush. Benchmark: Results log below.

Findings (review or running; none by typecheck):
1. Task 6 (running): `telemetry_rollups` PK without the source partition made two partitions flushing the same window overwrite each other. Fixed: partition in the PK, `Store.Rollups` SUMs over partitions (exact: a session lives on one partition).
2. Final review: a late-only idle partition left a stale checkpoint, which would brick a restart once retention passed it. Fixed (records that open no window still advance the checkpoint) + test.
3. Review: int64 overflow bypassed the 24h range guard in gRPC `GetRollups`. Fixed (`from_ms < 0` rejected before the range check) + test.
4. franz-go's `NoResetOffset` is per client, so `rollup.Run` builds its own consumer client (out-of-range = error, never a fallback).
5. Review: ingest did one `ProduceSync` per event (500 round trips per batch); now one batched `ProduceSync`.
6. pgx/kadm latest need Go 1.25+ and `GOTOOLCHAIN=auto` silently bumps `go.mod`. Pinned (franz-go 1.19.5, kadm 1.16.0, pgx 5.7.5, grpc 1.73.0; protoc-gen-go v1.36.6, protoc-gen-go-grpc v1.5.1), `GOTOOLCHAIN=local` for `go get`.
7. A gRPC dial to `localhost:<port>` timed out on this machine while `127.0.0.1` worked (not root-caused); `TELEMETRY_GRPC_URL` defaults to `127.0.0.1:50051`.
8. Benchmark honesty corrections (review): per-core and RSS figures corrected, producer-default and rollup-work asymmetries disclosed (Results log).
9. Kafka transactions not used: checkpoint atomicity comes from the Postgres tx, so the Phase 5 transaction blocker does not apply here.

OPEN, parked (not fixed):
- Single instance, no producer fencing; idle flush is wall-clock dependent (a replay can differ after one).
- 1h retention: rollups older than 1h cannot be rebuilt; a restart whose checkpoint is outside the log fails loudly. A topic recreated and already past the checkpoint resumes mid-log silently.
- Ingest + gRPC unauthenticated, plaintext, all interfaces, no rate limit (bot scores can be pushed under a victim sessionId); `X-Forwarded-For` spoofable; `ipHash` unsalted = pseudonymous only.
- No TTL on `telemetry_rollups`/`telemetry_bot_scores`; `./x lag` cannot see telemetry.
- Ingest session-id charset allows a leading `_`/`-` that the gateway SAFE_ID rejects (bot-score route 400s for those).
- No Nest app-boot / real grpc-js client test for the gateway route; Node baseline not typechecked; k6 `firehose.js` replaced by the Go loadgen (k6 unavailable; oversell + onsale k6 still not run).
- Earlier phases' items unchanged.

## Phase 8 — closing notes

Spec: `docs/superpowers/specs/2026-11-23-phase8-gate-scanning-design.md`; plan: `docs/superpowers/plans/2026-11-23-phase8-gate-scanning.md`.
Built task-by-task with an independent review after each. Spec calls were the assistant's defaults (user: "just draft it with your defaults"), not user decisions.

Verified: `NX_SKIP_NX_CACHE=true ./x check` green, 19 projects, 52 tasks, 6m02s. An earlier run failed `@seatlock/workflow:test`: the saga e2e `beforeAll` timed out (180s) catching up on `events.v1` (~40k events of accumulated dev history, infinite retention). Master failed identically (66 passed / 11 skipped), so pre-existing. Fixed by run-scoping: saga and expiry specs use private events + snapshots topics (`SEAT_WRITER_EVENTS_TOPIC`/`SEAT_WRITER_SNAPSHOTS_TOPIC` on the writer, `WORKFLOW_EVENTS_TOPIC`, `PROJECTOR_EVENTS_TOPIC`); workflow tests 77/77 in 211s. The waiting-room and gate e2es already ran on private topics.
Gate e2e (`apps/projector`, 7 scenarios): 3 consecutive uncached passes 105/100/99s, 98s after the review fix; `./x check` ran the projector target green. `buf lint`/`buf breaking` clean (Task 1).

Findings (review or running; none by typecheck):
1. No ticket concept existed (a confirmed order ended at SOLD seats): tickets are derived from `OrderConfirmed` (+ new `seatIds`), never stored; old facts have none, so no tickets for pre-Phase-8 orders.
2. `causationId` defaulting: scans have no upstream cause and `packEnvelope` mints `eventId`; fixed with an optional-`causationId` `PackMeta` (default = the envelope's own `eventId`) rather than widening `EnvelopeMeta` (that broke the workflow typecheck).
3. Empty-`performanceId` ticket request returned a broken result; now 409. Manifest is built before the produce so a failure does not leave a half-applied sync.
4. Hostile ids (`constructor`, `__proto__`) in the fold: own-property guards (`hasOwn`) + hostile-id specs; codec int range guards; NaN/non-finite guards in the scanner (`acked`, `applyManifest`).
5. `ticketId = orderId:seatId` contains `:`, which `SAFE_ID` rejects: the gateway validates ticketId as two `SAFE_ID` parts joined by one `:`.
6. Invalid-credential scans have no trustworthy ticketId: device outbox entries carry `''`; the gateway substitutes `invalid:<gateId>-<deviceSeq>` before producing (gate-codec rejects empty ids).
7. Redis projection: no `HINCRBY` (redelivery would double count); every scan stored under its own `gateId#deviceSeq` field, counts derived at read time, min-`scannedAtMs` merge atomic in Lua. Fold keeps min timestamp on a conflicting redelivery of the same identity (commutativity).
8. Tie-break (`scannedAtMs`, `gateId`, `deviceSeq`) and min-merge are proven by a mutation-checked e2e (unconditional HSET + deviceSeq-before-gateId made scenarios 6 and 7 fail).
9. The projector `test/` was never typechecked (added `tsconfig.spec.json`) and `tools/scripts` had no typecheck (added; it also typechecks the Node bench baseline, which passed). The projector vitest config needs `fileParallelism: false` (two spawning specs on port 3002).
10. `ensureTopics` is now unconditional at api-gateway startup (so `scans.v1` exists), which makes a broker outage fatal at boot.

OPEN, parked (not fixed): see `CLAUDE.md` § STATE Gaps (Phase 8). Main ones: shared gate key unbound to `gateId`; no key rotation; no pre-Phase-8 tickets; clock skew can mislabel `first`; no web UI; duplicates never acted on; truncation caps partial; revoked set unbounded; locale-dependent Lua string compare; gate-report not a consistent snapshot; unauthenticated tickets route; no Nest app-boot test; gate-sim not in the e2e; 
- Earlier phases' items unchanged.

## Results log

### Phase 2 — k6 oversell proof (run in Phase 9, k6 v2.4.0 binary in `~/.local/bin`)

`tools/k6/run-oversell.sh [vus]` seeds a fresh performance, races N VUs for seat `A-1` through `POST /api/performances/:id/holds`, then `tools/scripts/src/tally-events.ts` replays the performance's `events.v1` partition and asserts on the log (not the read model/HTTP).
Result (200 VUs, one machine, all 6 services native): 200/200 accepted (202), http p95 229ms; events.v1: **SeatsHeld 1, SeatsHeldRejected 199 (all `SEAT_NOT_AVAILABLE`), 0 oversold**. Not mutation-checked (a deliberately broken writer was not run against it).

### Phase 9 — scale profiles, onsale, writer ceiling (measured on this one machine, all services native, k6 v2.4.0)

- **Profiles**: `SEAT_PROFILE=theatre|arena|stadium tsx tools/scripts/src/seed-performance.ts <id>` -> 2k / 20k / 50k seats (rows x cols 40x50 / 100x200 / 250x200). Stadium failed first: the one `SeedPerformance` (~1.7MB) exceeds Kafka's 1MB `message.max.bytes`. Fixed: broker `KAFKA_MESSAGE_MAX_BYTES=8388608` (docker-compose, Kafka container recreated, volume kept) + `KafkaProducer` default `message.max.bytes` 8MB. Stadium then crashed the Postgres projector (50k-row upsert > 65535 bind params, poison-message loop): `seat-projection.repository` now chunks upserts/updates by 5000. Verified: stadium seed projected 50000 seats to Redis, group lag 0.
- **Onsale (waiting room, `tools/k6/onsale.js`, 200 VUs, gate on, batch 10 / tick 1s / capacity 100)**: 200/200 admitted, 800/800 checks, join->token p95 20.1s (min 2.1s, median 11.5s = 20 ticks x 10), http p95 18ms. `http_req_failed` 9.3% is the script's own expected 401s (token-less hold) plus polls before the ticket is projected, not errors.
- **Sustained write load (`tools/k6/run-lag.sh`)**: projector lag stayed <= 1 event at 500 and ~2000 holds/s offered (1975/s achieved, 736 dropped iterations, http p95 90ms). That only measured the PROJECTORS; the seat-writer was the real bottleneck (below) and its backlog is not in `./x lag` (that command only reads events.v1 consumers).
- **Writer ceiling (the Phase 9 headline)**: seat-writer processed ~53 commands/s (17ms median per command) with ~160k seats on its partitions vs 2000/s offered. Root cause, measured by micro-benchmark: seat-map `apply` did `{...state}` over the whole partition per event: apply(SeatsHeld) 0.74ms @2k seats, 8.75ms @20k, 88ms @100k, 189ms @200k. Same antipattern in `readSnapshot` (restore O(seats^2); a restart of the writer with ~160k seats pinned a core for 10+ min). Fixed: `applyInPlace` (single mutating implementation; pure `apply` = copy once + applyInPlace, specs prove identical states and no input mutation), writer folds in place, `readSnapshot` fills in place. After the fix the writer restarted READY on all 6 partitions (163,669 seats loaded) and the 15,001-hold backlog is fully in events.v1 (15,001 SeatsHeld, 0 oversold).
- **ExpireHold/Confirm index (done)**: `decide(ExpireHold|ConfirmReservation)` scanned every key of the partition. Now a derived `performance -> holdId -> seat keys` index in a `WeakMap` keyed by the state object (state shape and snapshots unchanged): `applyInPlace` maintains it once it exists, `decide` builds it lazily, a pure `apply` copy gets a fresh one. Spec: 3000-step random walk where every decision from the incrementally maintained index equals the decision on a fresh copy (index rebuilt from scratch); mutation-checked (removing the index update on `HoldExpired` fails it). Emitted `seatIds` of those two commands are now sorted (numeric collation) so they do not depend on how the index was built. `CancelPerformance` still scans the partition (rare).
- **Producer linger (done)**: the writer awaits every send serially, so librdkafka's default `linger.ms=5` was pure latency: sequential awaited send 6.50ms (default) vs 1.23ms (`linger.ms=0`) on this box (acks unchanged); set on the seat-writer producer only.
- **Writer throughput after the three fixes**: bursts of 500 commands per ~1.1s (~450/s, incl. one 0.25s snapshot per 500) vs 53/s at the start (~8x); 4200 commands/10s observed while draining a backlog. Not a sustained number: see next bullet.
- **Group flapping: root cause found and fixed.** With ~234k seats the seat-writer's member was dropped from its group every ~60-70s (each time: revoke snapshots, all partitions re-restored ~35s, redelivered commands). librdkafka debug (`cgrp,consumer,protocol`, temporary) showed `OffsetCommit` round-trips growing linearly while processing (6ms -> 1.6s -> 15s, 4,506 commits, p50 4.5s) and one `Heartbeat` response at 3s: `PartitionedCommandConsumer` committed after EVERY command, the single-node group coordinator answers ~100 commits/s, so a queue built and the heartbeats (same coordinator) timed out the 6s session. It only appeared once the throughput fixes pushed the writer past ~100 commands/s. Fix: commits are coalesced (latest offset per partition, flushed 200ms after the first pending one, `commitSync` on revoke and stop). After: commit RTT p50 5.3ms / max 9.6ms (152 commits in the same window), writer sustained ~490 commands/s for 30s+, no member failures in 6 minutes. Trade-off: a crash now redelivers up to ~200ms of handled commands instead of one (at-least-once as before; widens the known crash-redelivery gap D slightly). Unit spec added (coalescing + sync flush on stop); the live `partitioned-command-consumer.integration.spec.ts` and the rest of `@seatlock/messaging` test pass. `EventConsumer` (projectors) got the same fix afterwards, see the projector investigation bullet.
- **Concurrency audit of the Phase 9 writer changes (read-only, no tests run by the auditor)**: no oversell/double-seat sequence found in the in-place fold, the lazy hold index, or the coalesced commits (commit only after `onMessage` resolves, flushed synchronously after the revoke snapshot and before `unassign`; snapshot-then-commit order is safe). Widened, not new: after a HARD crash up to ~200ms of handled commands are redelivered, and because restore does not rebuild idempotency keys from replayed `SeatsHeld` (gap D), a redelivered `HoldSeats` can report `SEAT_NOT_AVAILABLE` to the buyer who holds the seat, or recreate an expired hold. FIXED right after: `restorePartition` now records the `holdId` of every replayed `SeatsHeld`/`SeatsHeldRejected` into the idempotency cache (the wire key is the holdId by construction). Test-first: the new `kill-the-writer` case (hold, SIGKILL, restart, resend the same key) failed with a `SeatsHeldRejected` for the owning buyer, passes after; full seat-writer target 9/9 uncached. Not covered: a key older than the 10k-entry LRU window, and a retry after the snapshot cache evicted it. Latent: a duplicate `PerformanceSeeded` from a zombie writer would leave a stale index entry (state unaffected, `apply` guards on holdId).
- **Projector investigation (Phase 9, found after the lag runs).** The 'slow projector groups' were two bugs in `EventConsumer`, not slow handlers. (1) Memory: flowing mode ('data' + unbounded promise chain) had no backpressure, so a projector with a ~455k-event backlog buffered it all: RSS 3.7GB within ~40s of starting, then `FATAL ERROR: Ineffective mark-compacts near heap limit ... JavaScript heap out of memory` (~4GB); the Nx serve wrapper then sat 'waiting for changes to restart', so the projector stayed silently DEAD for ~15 min (found by `./x lag` not moving and no log lines after the crash). (2) Commits: one OffsetCommit per message, so committed lag trailed real progress by ~30x (Redis group: ~5,500 events/s processed vs ~180/s of lag drain; Postgres ~1,000/s processed vs ~500/s), and every crash re-read everything since the last commit, so the backlog never converged. The earlier 'Redis group drains slower' reading was this artifact, not Redis. Fix: `EventConsumer` is now a one-batch-at-a-time consume loop (like `PartitionedCommandConsumer`) with the shared `OffsetCommitter` (coalesced commits, sync flush on stop). Measured after: projector RSS 535 -> 400-570MB flat; committed lag now tracks processing (Redis group 368k -> 84k in ~60s at ~5-6k events/s, drained to ~0 in ~2.5 min; Postgres ~1k events/s, 288k -> ~0 in ~8 min); no crash. The Postgres group is inherently ~6x slower per event (one DB round trip per event vs one Redis HSET), which is not a bug. Unit specs added (`event-consumer.spec.ts`: no next fetch until the batch is handled, coalesced commits + sync flush on stop; `offset-committer.spec.ts`); `@seatlock/messaging` and `@seatlock/projector` test targets pass uncached. Not changed: the projectors still log every projected event at info (their jsonl files reached 421MB and 878MB, against the no-info-in-hot-loops convention).
- **Restore time root cause (found while a later `./x check` timed out)**: the compacted `snapshots.v1` never compacts its single active segment and each snapshot carries the whole partition state every 500 commands: partition 0 = 527MB for ~63k live seats (`events.v1` partition 0 = 37MB), `readSnapshot` 14.4s, six partitions ~60s before the writer serves. Test side fixed (seat-writer specs now use run-scoped events + snapshots topics, `kill-the-writer` 185s -> 34s). FIXED afterwards, see the next bullet.
- **Snapshot compaction + write amplification (fixed)**: (1) `snapshots.v1` is now created with `segment.ms=300000` and `min.cleanable.dirty.ratio=0.1` (`SNAPSHOT_TOPIC_CONFIG` in `ensure-topics.ts`; the broker default only closes a segment at 1GB / 7d, and only closed segments are compacted). The existing dev topic was altered with `docker run --rm --network host apache/kafka:4.1.1 kafka-configs.sh --bootstrap-server localhost:19092 --alter --entity-type topics --entity-name seatlock.snapshots.v1 --add-config segment.ms=300000,min.cleanable.dirty.ratio=0.1`; a segment only rolls on the next append, so partitions with no recent snapshot write needed one (an identical idempotency row was re-appended). (2) The writer writes a row only for performances with a state-changing event since their last row (`onlyPerformances`, dirty set per partition, cleared after a fully produced snapshot; rejections do not dirty) and a periodic snapshot also waits >= 30s since the partition's last one (revoke snapshot never gated). Measured on the dev topic: partition sizes 532/308/314/58/8/144 MB -> 15/5/5/4/8/5 MB; `readSnapshot` 14.4/10.6/9.9s (partitions 0/1/2) -> 1.6/1.2/1.2s with identical restored state (62,861 / 84,809 / 75,469 seats, same offsets, 365,385 seats loaded in total); writer had all 6 partitions READY ~9s after process start (was ~40-60s). Specs: `writeSnapshot onlyPerformances` unit specs, a live partial-snapshot restore spec (clean performance from its older row, changed one from the newer row, replay offset = newest), topic config asserted on the broker in `ensure-topics.integration.spec.ts`. The pre-existing mid-snapshot crash gap is fixed in the next bullet.
- **Mid-snapshot crash gap (fixed)**: a snapshot is several rows produced one after another (performance rows, then the idempotency row), and restore resumed from the MAX row offset, so after a crash in the middle some performances had rows at the newer offset N and others only at the older one, and the latter silently lost the events in between (a held seat looked free and could be resold). Fix, no atomic write needed: `readSnapshot().offset` is now the idempotency (completion-marker) row's offset, i.e. the last COMPLETE snapshot, and `rowOffsets` reports each performance row's offset; restore replays from `offset + 1` and skips applying an event to a performance whose row (written by an unfinished snapshot) is already accurate to that event's offset (still recorded for idempotency keys and `lastEventOffset`). Compaction-safe: the newer row is the one used, so it never needs the superseded older one. Test-first: a live spec crafts a complete snapshot, then an unfinished one that rewrote only one of two performances, and restarts a writer: with the old rule a held seat was sold again (`SeatsHeld` instead of `SeatsHeldRejected`), with the fix it is refused and a free seat is accepted; plus a `readSnapshot` spec (offset 10, row offsets 20/10 for rows at 20 and 10). seat-writer target 14/14 uncached.
- **Sustained 2000/s offered, 30s (`tools/k6/run-lag.sh 2000 30`, after all fixes)**: 58,840 accepted (1960/s, http p95 118ms, 1159 dropped iterations by k6), and the writer produced all 58,840 `SeatsHeld` (0 rejected, 0 oversold) with no group-member failures. Writer-side ceiling is now ~500/s sustained (it kept up by backlog drain, not in real time; offered 1960/s). Projectors are now the lagging side: after the run the two seat-map groups drained at very different rates (one ~1,700 events/s, the other ~100 events/s, order from `./x lag`: Postgres then Redis, so Redis was the slow one; not investigated).

- **Chaos (`pnpm exec tsx tools/scripts/src/chaos.ts <writer-kill|kafka-restart|projector-outage> [rate=150] [seconds=15]`, needs `./x up`, gateway gate off, docker)**: fresh 1-row performance, ~150 holds/s of distinct seats for 15s, one fault injected at t=5s (process-group SIGKILL of the seat-writer / `docker restart seatlock-kafka-1` while the load keeps running / SIGKILL of the projector, brought back only after the load), then it waits and asserts on STATE: every request the gateway accepted (202) is exactly one `SeatsHeld` in events.v1 (replayed), no seat held twice, the Redis read model (gateway seatmap) equals the held set. Results, one run each: `writer-kill` PASS (2250 accepted, 2250 in log, 0 lost, 0 double, converged); `kafka-restart` PASS (2250/2250, 0 request failures: the gateway producer rode out the broker restart; the first attempt only passed because a sync `docker restart` froze the load loop, so it was rewritten async and rerun); `projector-outage` PASS (2235/2235, read model caught up after restart). Caveats: one run each, not repeated; the verifier was not mutation-checked; broker downtime was not measured; hold TTL expiry is not exercised (runs finish well inside 300s); Postgres projection is not asserted (Redis only); the dev log carries ~290k seats so each writer restart costs ~40-50s of partition restore.
- **Not covered by chaos**: Redis or Postgres restart/wipe (Redis runs `appendonly no`, so a restart loses the read model and the projector will NOT re-fill it without a consumer-group reset, a known rebuild step, not tested here), RabbitMQ restart during hold expiry or a saga, network partition/latency injection (Toxiproxy was dropped, decisions #22), a second concurrent writer (no producer fencing).

### Phase 6 — waiting room (measured; tick 100ms, batch 3, capacity 5, TTL 3s, one host)

- 50 sequential joins produced in 333-373ms; 50 tickets admitted, each leaving right after admission, in 4.7-5.0s from the first join (~10 tickets/s: slot turnover = tick + leave round-trip).
- Workflow READY (all 6 waiting-room partitions) ~6.3s after SIGKILL (bounded by the 6s session timeout); cold start 8.6-11.1s.
- Projection rebuild from zero, 83 `wr:*` keys, ~8.4s including projector process start.
- `tools/k6/onsale.js` created but NOT RUN (k6 unavailable), like the oversell proof. Needs api-gateway with `WAITING_ROOM_ENABLED=true` + `ADMISSION_SECRET`, seat-writer, projector, workflow, and a seeded performance. Record: join->token p95, admitted count vs capacity.

### Phase 7 — telemetry ingest benchmark (Go vs Node)

Same endpoint (`POST /v1/events`), same validation rules, same envelope, one 50-event batch per HTTP request, explicit partitions (3), acks=all. Go hands the whole batch to one `ProduceSync` call; Node has no batch API and issues 50 `producer.send` calls (one per event) in a `Promise.all` per request.
Go = `apps/telemetry` (franz-go, `ProduceSync` per batch); Node = `tools/scripts/src/bench-node-ingest.ts` (plain `node:http` + `libs/messaging` `KafkaProducer`, one produce per event in a `Promise.all`; NOT a Nest service).
Load = `apps/telemetry/cmd/loadgen`: 64 connections, batch 50, 30s, 2000 sessions (50 bots), 3 runs each, run-scoped topics/schemas, median reported.
Reproduce: `set -a; eval "$(rg '^(KAFKA_BROKERS|POSTGRES_URL)=' .env.example)"; set +a; tools/scripts/bench-ingest.sh go <runid>` and `... node <runid>` (needs infra up, ports 3005/50051/3006 free; delete `seatlock.telemetry.bench.*` topics and `t_bench_*` schemas after).

Asymmetries (read before the numbers):
- The Go process also runs `rollup.Run` (Kafka consumer of the same topic + Postgres windowing/upserts) and the gRPC server; Node only ingests. Go's CPU, RSS and Kafka load include rollup work Node never does, so the comparison understates Go's ingest-only efficiency.
- Producer defaults differ and neither side sets them (checked in franz-go 1.19.5 `kgo/config.go` and the bundled librdkafka `CONFIGURATION.md`): linger 0 (franz-go) vs 5ms (librdkafka `linger.ms`); franz-go compresses with snappy by default (preference `[snappy, none]`) while librdkafka's default is none; franz-go is idempotent by default (librdkafka `enable.idempotence=false`). Go therefore pays snappy CPU that Node does not.

Machine caveat: 12 logical cores (`nproc`), 15.6GB RAM total (~6GB budgeted for this project), shared with Compose infra (Kafka/Postgres/Redis/RabbitMQ) and the load generator itself, which runs on the same host and competes for CPU. Single-node Kafka, replication 1. CPU% = delta of /proc utime+stime per second (100% = one core), RSS via `ps`. Numbers are for relative comparison on this box only.

| Metric (median of 3) | Go | Node |
|---|---|---|
| events/s accepted | 360,090 | 43,907 |
| request p50 / p95 / p99 (ms) | 6.64 / 16.09 / 23.37 | 69.86 / 101.41 / 142.90 |
| server CPU avg | ~645% (6.5 cores) | ~139% (1.4 cores: event loop plus librdkafka native threads) |
| server RSS avg / peak | 760 MB / 1,165 MB (per-run peaks 1,142-1,232) | 328 MB / 336 MB |
| errors | 0 | 0 |

Raw (`loadgen -json` + sampler; Go runs, then Node runs):

```
go   run=1 requests=218681 accepted=10934050 eventsPerSec=364419 p50=6.57 p95=16.09 p99=23.37 cpuAvgPct=645 rssPeakMB=1232 rssAvgMB=778
go   run=2 requests=216090 accepted=10804500 eventsPerSec=360090 p50=6.64 p95=16.07 p99=24.01 cpuAvgPct=647 rssPeakMB=1142 rssAvgMB=760
go   run=3 requests=212857 accepted=10642850 eventsPerSec=354674 p50=6.79 p95=16.13 p99=23.14 cpuAvgPct=639 rssPeakMB=1165 rssAvgMB=720
node run=1 requests=26550  accepted=1327500  eventsPerSec=44216  p50=69.63 p95=102.85 p99=142.90 cpuAvgPct=139 rssPeakMB=334 rssAvgMB=328
node run=2 requests=26330  accepted=1316500  eventsPerSec=43863  p50=69.86 p95=100.73 p99=160.50 cpuAvgPct=139 rssPeakMB=336 rssAvgMB=328
node run=3 requests=26357  accepted=1317850  eventsPerSec=43907  p50=70.26 p95=101.41 p99=139.79 cpuAvgPct=139 rssPeakMB=336 rssAvgMB=329
```

Findings:
- Go ~8.2x throughput, ~6x lower p95 here. Go used ~6.45 cores to Node's ~1.39 (measured CPU, same basis throughout): per measured core Go is 360,090/6.45 = ~55.8k vs 43,907/1.39 = ~31.6k ev/s, ~1.77x per core, despite Go also doing rollup work and snappy compression (see Asymmetries). Node was not clustered (a single event loop plus librdkafka threads), so a fair "Node scaled out" comparison needs `cluster` workers; not done. Node used ~2.3x less RAM; Go's RSS (~0.7-1.2GB) is dominated by franz-go produce buffering at this rate plus rollup state, not leaks (each run is a separate process).
- Not equivalent in two small ways: Node sets `occurredAtMs` to receive time and omits `ipHash` (no per-request sha256); both favour Node slightly.
- Bot verification (Go, 15s run, 50 bots among 2000 sessions, then waited for window close): `GetBotScore` for bot-0/1/25/49 = score 100, reasons HIGH_RATE + HOLD_WITHOUT_VIEW + UNIFORM_TIMING. Human sessions scored 50 (HIGH_RATE only): at benchmark speed every session gets ~180 ev/s, so the "human" half is not human-like; rules behave as specified, the loadgen cannot throttle per session without losing throughput.
- Each Go run ingested ~10.8M events into a 3-partition 1h-retention topic (~3GB wire); topics and schemas were dropped afterwards.
