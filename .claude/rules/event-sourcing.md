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

Snapshot = `{ partition, offset, seats: {seatId: {status, holdId, expiresAtMs}} }`, written every
N commands (default 500) and on revoke. Snapshot writes are idempotent; the compacted topic keeps
only the newest per key.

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

## Idempotency

- Commands carry a client-supplied `idempotencyKey`. The writer keeps a bounded LRU of recent keys
  per partition and returns the prior outcome instead of re-acting.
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
