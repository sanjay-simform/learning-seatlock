# Event sourcing (as implemented here — not the textbook version)

Kafka is the store, so this differs from a Postgres/`expectedVersion` implementation. Read
`architecture.md` § "Why single-writer" first.

## Aggregate contract

Aggregates are **pure**: `(state, command) → Result<Event[], Rejection>`. No I/O, no clock, no
random, no DI. Time and ids arrive as command fields. This is what makes them trivially testable
and replay-deterministic.

```
decide(state: SeatMapState, cmd: Command): Event[] | Rejection
apply(state: SeatMapState, evt: Event): SeatMapState   // fold, must be total
```

`apply` must never throw and never reject — events are facts that already happened. Any validation
belongs in `decide`.

## Naming

- Commands: imperative — `HoldSeats`, `ConfirmReservation`, `CancelHold`.
- Events: past tense, immutable fact — `SeatsHeld`, `ReservationConfirmed`, `HoldExpired`.
- One event per state change. Do not batch unrelated changes into a fat event.
- Events carry the *minimum* to rebuild state, plus enough denormalized detail for projections
  to avoid a lookup (e.g. include `priceTierId` and `seatLabel`, not just `seatId`).

## Event evolution — the rule that avoids pain later

Events are permanent. Never change or remove a field. Only add optional fields. A breaking change
means a new event type (`SeatsHeldV2`) and `apply` handling both. Protobuf field numbers are
append-only; `buf breaking` enforces this in the `x check` script.

## Single-writer lifecycle

```
partition assigned
  → read seatlock.snapshots.v1 for this partition (compacted: last snapshot wins)
  → seek commands topic to snapshot.offset + 1
  → replay remaining commands into memory (no events emitted during replay)
  → mark partition READY, begin serving
partition revoked
  → stop accepting, flush snapshot, commit offset
```

Until a partition is READY, commands for it are **not** processed — the writer pauses that
partition rather than acting on incomplete state. Serving stale state would allow oversell.

Snapshot = `{ partition, offset, seats: {seatId: {status, holdId, expiresAtMs}} }`, one row per performance, written every
N commands (default 500, and at most every 30s per partition) and on revoke; only performances with an event since their last row are rewritten. Snapshot writes are idempotent; the compacted topic keeps
only the newest per key. The idempotency row is produced LAST and is the completion marker: `snapshot.offset` is ITS offset (the last complete snapshot), never the max row offset, and a performance row newer than it (an unfinished snapshot) is not re-applied during replay (restore skips events at or below that row's own offset).

## Hold TTL and expiry

- `HoldSeats.ttlSeconds` (optional) -> `SeatsHeld.expiresAtMs` = command `now` + ttl (aggregate stays
  pure; api-gateway sets `ttlSeconds` from `HOLD_TTL_SECONDS`, default 300). Snapshots persist
  per-seat `expiresAtMs`.
- `ExpireHold { performanceId, holdId, nowMs }` is issued by `workflow` when its RabbitMQ timer fires.
  `decide` takes the performance's seats that are `HELD` under that `holdId`: none ->
  `HoldExpireRejected` `HOLD_NOT_FOUND`; all of them have `expiresAtMs <= nowMs` ->
  `HoldExpired { seatIds, holdId }`; otherwise -> `HoldExpireRejected` `NOT_YET_EXPIRED`
  (so a hold without a TTL never expires). `workflow` logs `NOT_YET_EXPIRED` as a warning.
  Duplicate/late timers are therefore harmless; `workflow` never inspects seat state.
- `ExpireHold` is not in the writer's idempotency cache (that key extraction is `HoldSeats`-only);
  `decide` itself is idempotent.

## Reservation confirm and performance cancel

- `ConfirmReservation { performanceId, holdId, nowMs }` (issued by the saga host, `nowMs` = host clock like `ExpireHold`):
  all seats `HELD` under `holdId` and unexpired (`nowMs < expiresAtMs`, or no TTL) -> `ReservationConfirmed { seatIds, holdId }`;
  a repeat confirm (nothing HELD, seats already `SOLD` under that hold) re-emits the same `ReservationConfirmed`
  (consumers — saga, projector — must tolerate the duplicate); otherwise `HoldConfirmRejected` `HOLD_NOT_FOUND`
  (also an expired hold: `HoldExpired` may not have run yet).
- `SOLD` keeps its `holdId`. `HoldExpired` never frees a `SOLD` seat (`apply` only touches seats `HELD` under that hold).
- `CancelPerformance { performanceId }` -> `PerformanceCancelled { seatIds }`: every seat of the performance becomes `CANCELLED`
  (terminal). Unknown or already fully cancelled performance -> no event.

## Saga (checkout)

Pure machine `checkoutMachine` in `libs/domain/src/lib/checkout` (same `{initial, decide, apply}` contract; state = orders
keyed by orderId). Hosted by `workflow` (`apps/workflow/src/app/saga/`), a stateful single writer per partition.

- Inputs (`SagaInput`): `StartCheckout`, `PaymentResult`, `RefundResult`, `PaymentTimeoutElapsed`, `RefundGaveUp`
  (on `saga-commands.v1`) + seat facts `ReservationConfirmed`, `HoldConfirmRejected`, `HoldExpired`, `PerformanceCancelled`
  (from `events.v1`). Facts (`SagaEvent`, on `saga.v1`): `CheckoutStarted`, `PaymentRequested`, `PaymentSucceeded`,
  `PaymentFailed`, `PaymentUnknown`, `ConfirmRequested`, `OrderConfirmed`, `RefundRequested`, `OrderRefunded`,
  `RefundStuck`, `OrderFailed`. Effects (`Charge`, `Timeout`, `Confirm`, `Refund`) are derived, never stored.
- Facts before effects: decide -> append facts (awaited) -> fold -> perform effects. An effect that fails throws; the
  restart replays `saga.v1` and re-emits `pendingEffects` (idempotent downstream). One decision = one fact group
  (`x-saga-group-*` headers); restore folds only complete groups, so a crash mid-append is re-decided from the redelivered input.
- Idempotent downstream: `paymentId` = `orderId`; `refundId` = `${orderId}:refund:${reason}`; `ConfirmReservation` is
  idempotent in the seat aggregate. Duplicate inputs make `decide` return `[]`.
- Payment: up to 3 attempts (`MAX_PAYMENT_ATTEMPTS`), each with a timeout; after the third -> `PaymentUnknown` +
  `RefundRequested(PAYMENT_UNKNOWN)` (the charge may have landed). A confirm rejected after payment -> `HOLD_LOST` refund.
  `PerformanceCancelled` refunds PAID/CONFIRMED orders of that performance (`PERFORMANCE_CANCELLED`).
- Late-payment rule: a `SUCCEEDED` `PaymentResult` after the order concluded "not charged" (FAILED / PAYMENT_FAILED /
  refunding for unknown) emits `PaymentSucceeded` + `RefundRequested(LATE_PAYMENT)` — never leak a charge.
- A `RefundResult` is tied to its refund by `reason`; a non-matching one is ignored. `NOT_CHARGED` from REFUNDING/REFUND_STUCK -> `OrderFailed` (unless a charge was observed: then it stays REFUNDING/REFUND_STUCK).
- `RefundGaveUp` (refund dead-lettered; carries that refund's `reason`, a non-matching one is ignored) -> `RefundStuck` -> status `REFUND_STUCK`. Terminal only for the `StartCheckout`
  gate: a matching `SUCCEEDED` refund (e.g. after `./x dlq requeue payment.refund`) resolves it to `REFUNDED`.
  A matching `NOT_CHARGED` (charge never observed) concludes it `OrderFailed(NOT_CHARGED)` from `REFUND_STUCK` too, so a
  charge landing later hits the late-payment rule and is refunded (fixed in the Phase 5 final review; a reproduction found a
  leaked charge: stuck -> requeue answers `NOT_CHARGED` -> late `SUCCEEDED` was swallowed by `REFUND_STUCK`).
  A late `SUCCEEDED` on a stuck unknown-outcome refund (charge not yet observed) emits `PaymentSucceeded` +
  `RefundRequested(<same reason>)`: the order resumes REFUNDING with the charge observed (same refundId, idempotent
  at the PSP), so a `NOT_CHARGED` arriving afterwards is ignored. Either arrival order ends REFUNDED.
- Producer has no idempotence and no fencing: `apply` must stay set-not-accumulate so a duplicated fact is harmless.

## Waiting room

Pure machine `waitingRoomMachine` in `libs/domain/src/lib/waiting-room` (same `{initial, decide, apply}` contract; state = performances ->
`{nextSeq, tickets}`, ticket = `{status, seq, admittedUntilMs?}`). Hosted by `workflow` (`apps/workflow/src/app/waiting-room/`), a stateful
single writer per partition (commands on `waiting-room-commands.v1`, facts on `waiting-room.v1`, same partition).

- Inputs: `JoinQueue`, `LeaveQueue`, `AdmitTick { performanceId, nowMs, capacity, batchSize, admissionTtlMs }`. Facts: `QueueJoined {seq, joinedAtMs}`,
  `TicketAdmitted {seq, admittedUntilMs}`, `TicketLeft`, `AdmissionExpired`. No effects; tokens are minted by api-gateway from the read model.
- `JoinQueue` of a known ticket -> `[]`; else `seq = nextSeq` (FIFO). `LeaveQueue` only WAITING/ADMITTED -> `TicketLeft` (frees an admitted slot).
- `AdmitTick`: expire first (ADMITTED with `admittedUntilMs <= nowMs`, ascending seq), then admit the lowest-seq WAITING tickets, slots =
  `max(0, min(batchSize, capacity - stillAdmitted))`; `admittedUntilMs = nowMs + admissionTtlMs`. At capacity / unknown performance -> `[]`.
- Terminal tickets (LEFT/EXPIRED) are kept (a re-join with the same ticketId stays a no-op; seq never reused). Cost: memory grows per ticket; a tick is O(tickets of that performance) per interval.
- `apply` MUTATES the state it is given (the performance's queue, in place): O(1) per fact, so restore/join folds are linear (20k facts: ~55s
  copy-per-fact -> ~13ms). The host owns its state exclusively; pass a fresh state per fold (`initial` stays pristine: a performance's first fact
  copies the top-level map and creates a fresh queue). Never reuse a state after applying to it.
- The host takes `max(tick.nowMs, Date.now())` for `AdmitTick`, so a stale tick left in the commands topic across a restart cannot admit with
  already-lapsed `admittedUntilMs`; `decide` stays pure.
- `apply` sets, never accumulates, with terminal-state guards: a duplicate/stale `TicketAdmitted` never revives a terminal ticket, LEFT/EXPIRED never
  overwrite each other (review caught the unguarded version).
- Restore = replay `waiting-room.v1` partition from 0 (no snapshots), folding every fact. Time is host clock in the command (`nowMs`), never read in `decide`.

## Gate scanning (a commutative projection, no host)

Tickets are derived, never stored: `ticketId = "${orderId}:${seatId}"` from `OrderConfirmed.seatIds` (Phase 8 field; pre-Phase-8 orders have none, so no tickets), credential signed on read
(Ed25519, `libs/ticket-credential`). `OrderRefunded` = revocation (projection set `order:perf:<pid>:revoked`).
- Scan fact `TicketScanned {performanceId, ticketId, gateId, deviceSeq, scannedAtMs, outcome}` on `scans.v1`; identity = `(gateId, deviceSeq)`. The device decides offline; only `ACCEPTED` counts as an entry.
- Fold `gateMachine` (`libs/domain/src/lib/gate`, `{initial, apply}`, no `decide`): per ticket a set of accepted entries keyed `${gateId}#${deviceSeq}`; commutative + idempotent, so arrival order and redelivery do not matter
  (property test over 40320 permutations). No single writer, no host, no snapshots: it runs as the projector's `gate-redis` group and is rebuildable from zero.
- `first` = min by `(scannedAtMs, gateId, deviceSeq)` (tie-break order is load-bearing); status `ENTERED` (1 entry) / `DUPLICATE_ENTRY` (>1). Same identity redelivered with a different timestamp: min `scannedAtMs` wins (keeps commutativity; Redis side is an atomic Lua HSET-if-lower).
- No accumulating counters in Redis (redelivery would double count): every scan, accepted or rejected, is stored under its own `gateId#deviceSeq` field; counts are derived at read time.
- `scannedAfterRevocation` (gate-report) = ticket entered AND its order is currently revoked; derived at read time, not stored.
- Skew limit: a device with a skewed clock can mislabel which scan was `first`; the duplicate flag is symmetric and unaffected. Duplicates are only reported, never acted on.

## Telemetry windows (not an event-sourced aggregate)

`apps/telemetry` derives rollups + bot scores from `seatlock.telemetry.v1`; no `decide`/`apply` contract, no snapshots.
- Tumbling 10s windows by event time (`occurredAtMs`), watermark per partition = max event ts seen - 5s lateness; a window closes when the watermark reaches its end, or after 25s idle without accepted events (wall clock, so a replay can differ after an idle flush). Records for an already-closed window are dropped as late but still advance the checkpoint.
- Closing windows flush in ONE Postgres tx: rollups + bot scores + `telemetry_progress` checkpoint. That atomicity is why there is no Kafka consumer group. Upserts SET, never ADD, so a redelivered record or re-flush is harmless.
- Rebuild = fresh `TELEMETRY_PG_SCHEMA` (or cleared tables) + replay from log start; only the last 1h exists (topic retention), older rollups are not re-derivable.

## Idempotency

- Commands carry a client-supplied `idempotencyKey`. The writer keeps a bounded LRU of recent keys
  per partition and returns the prior outcome instead of re-acting. Restore rebuilds it: snapshot keys, then the `holdId` of every replayed `SeatsHeld`/`SeatsHeldRejected` (wire key == holdId), so a SIGKILL (no revoke snapshot) does not forget handled holds.
- Projections dedupe by `(aggregateId, version)` or natural key upsert. Assume every event can
  arrive twice.
- Never use "did this row already exist?" as idempotency — that races. Use the event's own identity.

## Replay / rebuild

Rebuilding a projection = new consumer group from offset 0, or reset the existing one:
`./x replay <group>`. This must be a routine, boring operation. If a projection cannot be rebuilt
from the log alone, that is a bug in the projection, not a reason to keep state elsewhere.

## Seat catalog is event-sourced too

The venue/seat/price-tier catalog is reference data, but it is **not** loaded from Postgres by
`seat-writer` — that would violate "Kafka is the only source of truth" and the boundary table's
"seat-writer never touches Postgres". Instead, a performance's catalog is established by a
`SeedPerformance` command producing a `PerformanceSeeded` event — the first event in every
performance's stream. `seat-writer`'s initial state for a performance is empty until this has
replayed. A seed script just publishes this command like any other; there is no special
bootstrap path.

## Phase 1 scope

Phase 1 implements `decide`/`apply`, the commands→events flow and the seat-map projection, with
**in-memory state and no snapshots** — the writer replays its partition from offset 0 on start.
Feeling that cost is the motivation for Phase 2. Do not add snapshots early.
