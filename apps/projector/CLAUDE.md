# projector

Read-model consumers. Writes Postgres + Redis; never commands, never business decisions.

## Groups (independent `EventConsumer`s in `src/main.ts`, not Nest's Kafka transport)
| Group | Topic | Writes |
|---|---|---|
| `seatlock.projector.seatmap-postgres` | events.v1 | seat rows |
| `seatlock.projector.seatmap-redis` | events.v1 | seat-map hash |
| `seatlock.projector.orders-redis` | saga.v1 | `order:<orderId>` hash (status, performanceId, holdId, updatedAtMs) |
| `seatlock.projector.waiting-room-redis` | waiting-room.v1 | zset `wr:<perf>:queue` (WAITING, score seq) + hash `wr:ticket:<perf>:<ticket>` |
| `seatlock.projector.gate-redis` | scans.v1 | `gate:<perf>:scans` hash (`gateId#deviceSeq` -> outcome), `gate:<perf>:ticket:<id>` hash (accepted `gateId#deviceSeq` -> min scannedAtMs), sets `gate:<perf>:entered` / `:duplicates` |

Each is droppable/rebuildable alone (`deleteConsumerGroup` + restart). See
`docs/specs/phase-3-independent-projections.md`.

## Orders projection (`orders-projection.ts`)
Plain in-order upsert, **no rank guard**: saga.v1 is ordered per partition, replay is in order,
redelivery re-applies the same status. A guard table would duplicate the checkout machine's
lifecycle (FAILED -> PAID -> REFUNDING is legal for a late payment). `updatedAtMs` = envelope
`occurredAtMs`, so rebuilds are byte-identical. Unknown types skipped; `SagaCodecError` rethrown.
The hash may transiently reflect a partial saga decision group (only divergent case: `PaymentSucceeded` without its
`RefundRequested` LATE_PAYMENT) until the saga host re-decides it.

## Waiting-room projection (`waiting-room-projection.ts`)
One atomic Lua script per fact with a status-rank guard (WAITING < ADMITTED < LEFT/EXPIRED): duplicates and stale
facts never regress a ticket or overwrite a terminal status. Spec runs against live Redis. `WaitingRoomCodecError` rethrown.

## Gate projection (`gate-projection.ts`)
No counters (a redelivery would double count): one atomic Lua script per fact, keyed by fact identity; counts are derived at read time
(api-gateway `gate-report`). HSET-if-lower keeps min scannedAtMs; scans hash keeps the smallest outcome string so ACCEPTED is never masked.
Order/redelivery independent, cross-checked against the domain fold in the live-Redis spec. `GateCodecError` rethrown.

## Test overrides
`PROJECTOR_EVENTS_TOPIC`, `PROJECTOR_SAGA_TOPIC`, `PROJECTOR_WAITING_ROOM_TOPIC` (private topics for integration tests), `PROJECTOR_SCANS_TOPIC`, `PROJECTOR_GATE_GROUP_PURPOSE` (default `gate-redis`), `PROJECTOR_WAITING_ROOM_GROUP_PURPOSE` (default `waiting-room-redis`; run-scoped group so a rebuild test never resets the shared one).
`main.ts` calls `ensureTopics` so a missing saga topic never breaks subscribe.

## Gotchas
Test target is live (Kafka/Redis/Postgres up, ports 3000 + 3002 free, `parallelism: false`, `fileParallelism: false`); see
`.claude/rules/testing.md` for spawn-a-service rules. `test/gate-reconcile.e2e.spec.ts` also spawns api-gateway (GATES_ENABLED,
`API_GATEWAY_SCANS_TOPIC`); `test/` is typechecked (`tsconfig.spec.json`).
