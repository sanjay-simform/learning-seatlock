# projector

Read-model consumers. Writes Postgres + Redis; never commands, never business decisions.

## Groups (independent `EventConsumer`s in `src/main.ts`, not Nest's Kafka transport)
| Group | Topic | Writes |
|---|---|---|
| `seatlock.projector.seatmap-postgres` | events.v1 | seat rows |
| `seatlock.projector.seatmap-redis` | events.v1 | seat-map hash |
| `seatlock.projector.orders-redis` | saga.v1 | `order:<orderId>` hash (status, performanceId, holdId, updatedAtMs) |

Each is droppable/rebuildable alone (`deleteConsumerGroup` + restart). See
`docs/specs/phase-3-independent-projections.md`.

## Orders projection (`orders-projection.ts`)
Plain in-order upsert, **no rank guard**: saga.v1 is ordered per partition, replay is in order,
redelivery re-applies the same status. A guard table would duplicate the checkout machine's
lifecycle (FAILED -> PAID -> REFUNDING is legal for a late payment). `updatedAtMs` = envelope
`occurredAtMs`, so rebuilds are byte-identical. Unknown types skipped; `SagaCodecError` rethrown.
The hash may transiently reflect a partial saga decision group (only divergent case: `PaymentSucceeded` without its
`RefundRequested` LATE_PAYMENT) until the saga host re-decides it.

## Test overrides
`PROJECTOR_EVENTS_TOPIC`, `PROJECTOR_SAGA_TOPIC` (private topics for integration tests).
`main.ts` calls `ensureTopics` so a missing saga topic never breaks subscribe.

## Gotchas
Test target is live (Kafka/Redis/Postgres up, ports 3002 free, `parallelism: false`); see
`.claude/rules/testing.md` for spawn-a-service rules.
