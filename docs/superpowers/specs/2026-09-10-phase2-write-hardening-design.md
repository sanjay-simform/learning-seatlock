# Phase 2 — Write Hardening: Design

Status: approved by user 2026-09-10. Branch: `phase/2-write-hardening`.

## Scope (from roadmap.md)

Snapshots + recovery for `seat-writer`: compacted snapshot topic, restore-on-assignment,
replay, idempotency keys, oversell proof under k6, kill-the-writer recovery test.

In-memory state stays (decisions.md #9 — no Redis/RocksDB for writer state). No changes to
`decide`/`apply` — the aggregate contract from Phase 1 is unchanged.

## Partition lifecycle

```
onPartitionsAssigned(partition)
  → lifecycle[partition] = RESTORING
  → snapshot-store.readLatest(partition)   // seek snapshots topic to start, keep last per key, read to end
  → apply seats + idempotency LRU from snapshot (or empty state if none found)
  → lifecycle[partition] = REPLAYING
  → seek commands topic to snapshot.offset + 1 (or 0 if no snapshot)
  → replay: decide+apply commands, but do NOT produce events or commit offsets during replay
  → on reaching current end-offset: lifecycle[partition] = READY
  → begin normal serving (decide → append event → commit offset → maybe snapshot)

onPartitionsRevoked(partition)
  → lifecycle[partition] = REVOKED
  → stop accepting new commands for that partition (in-flight ones finish)
  → snapshot-store.write(partition, currentOffset, seats, idempotencyKeys)
  → commit offset
```

Per-partition command handling checks `lifecycle[partition] === READY`; anything else pauses
(does not reject) — event-sourcing.md: "writer pauses that partition rather than acting on
incomplete state."

Snapshot write also fires every 500 commands processed (not only on revoke), via the same
`snapshot-store.write`. 500 is a hardcoded constant (not env-configurable — CLAUDE.md: no
config for a value that never changes operationally).

## Components

- `apps/seat-writer/src/partition-lifecycle.ts` — the state machine above. Exposes
  `isReady(partition)`, `onAssigned`, `onRevoked`, `recordCommand(partition)` (counts toward
  the 500-command snapshot trigger).
- `apps/seat-writer/src/snapshot-store.ts` — thin wrapper over `libs/messaging` producer/consumer
  for `seatlock.snapshots.v1`, keyed `performanceId:partition`. `readLatest(partition)` and
  `write({partition, offset, seats, idempotencyKeys})`.
- `apps/seat-writer/src/idempotency.ts` — bounded LRU, 10,000 keys per partition (fixed-count
  eviction, not TTL). `has(key)` / `record(key, outcome)` / `serialize()` / `restore()`.
  Snapshotted alongside seat state so a restored writer doesn't re-decide a command it already
  answered pre-crash.
- Existing consumer bootstrap wires rebalance hooks to `partition-lifecycle` and gates
  `decide`/`apply` calls on `isReady`.

No new `libs/` package — only `seat-writer` needs this in Phase 2; a shared event-sourcing
lib would be a one-implementation abstraction (decisions.md, CLAUDE.md both forbid this).

## Idempotency in the write path

Before `decide`: check LRU. Hit → replay the stored outcome, do not re-run `decide` or re-append.
Miss → run `decide`, append event(s), commit offset, then `record(key, outcome)`.

Accepted tradeoff: a crash between event-append and LRU-record can cause one reprocessing on
restore. Safe because `decide` is pure/deterministic (same command → same event) and downstream
projections already dedupe by `(aggregateId, version)` — this is the real safety net, not the LRU.
The LRU's job is avoiding *redundant* work in the common case, not being the sole idempotency
guarantee.

## Error handling

- Replay never double-applies: starts at `snapshot.offset + 1`, so already-snapshotted commands
  are never re-seen.
- `apply` stays total (Phase 1 contract, unchanged) — no try/catch needed in the fold.
- Snapshot write failure: log + rely on producer retry; do not advance the in-memory
  "commands since last snapshot" counter on failure, so the next periodic trigger retries.

## Testing (testing.md's 3 layers)

1. **Aggregate specs** — none new; `decide`/`apply` unchanged in Phase 2.
2. **Integration** (`apps/seat-writer/test`):
   - snapshot round-trip: write, restart consumer, assert restored state matches.
   - replay from `snapshot.offset + 1` skips already-applied commands.
   - kill-mid-flight: kill process after N commands, restart, assert via projection — no lost
     command, no oversell.
   - idempotency: replay same command twice across a restart, assert single outcome.
3. **k6** (`tools/k6/oversell.js`, extended): run with a mid-load writer restart, assert still
   exactly 1 success per seat, N-1 rejections.

## Out of scope for Phase 2

Payments, auth, waiting room, RabbitMQ, Go service, gate scanning (roadmap.md's "deliberately
out" list still applies). No changes to `libs/domain` aggregate contract.
