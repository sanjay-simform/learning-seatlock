# api-gateway

REST + OpenAPI (`/api`, docs `/api/docs`). Produces commands to Kafka; reads Redis read models. Never touches seat state.

## Routes
- `GET  /performances/:id/seatmap` — Redis seat map, **without holdId** (`publicSeatMap`)
- `POST /performances/:id/holds {seatIds}` -> 202 `{correlationId, holdId}`
- `POST /performances/:id/orders {holdId, paymentToken, amountCents}` -> 202 `{orderId, correlationId}`; hold NOT checked here (saga fails/refunds a bad hold)
- `POST /performances/:id/cancel` -> `CancelPerformance` (unauthenticated by design until admin auth lands)
- `GET  /orders/:orderId` -> Redis hash `order:<id>` (status, performanceId, holdId, updatedAtMs; projector-written); 404 if empty

## Rules
- holdId is server-minted (never accepted in the body). Optional `Idempotency-Key` header (1..200 chars): holdId = `hold-`+sha256(`perf:key`)[0..32]; no header: uuidv7. The wire idempotency_key is always the holdId (scoped, so no cross-client/performance collision); a retry returns the same holdId and seat-writer drops the dupe.
- **holdId is the checkout capability** until auth exists: whoever knows it can `POST /orders` for that hold. So it is never public — stripped from the seatmap response and from realtime-gateway's snapshot/deltas (`publicSeatMap`/`publicSeatDeltas` in `libs/seat-map-codec`); only the client that made the hold learns it, from its own `POST /holds`. Redis/Postgres projections keep it. Two clients choosing the same `Idempotency-Key` for the same performance share one derived holdId — by design of client-chosen keys (the key is the client's secret).
- `amountCents` is client-chosen and never checked against a price (no price catalog yet, only `priceTierId`). Known gap.
- Parked (item B): a retry with the same Idempotency-Key AFTER the hold expired is dropped by the writer's idempotency cache, or accepted after a restore from an older snapshot (cache not rebuilt from replay). Known, tracked.
- Every `:id`/`:orderId` goes through `ParseSafeIdPipe` (`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`; no `::`) -> 400.
- `CommandProducerService`: `send()` -> `seatlock.commands.v1`, `sendSagaCommand()` -> `seatlock.saga-commands.v1`; both key=performanceId with explicit `partitionForKey` (mandatory).

## Gotchas
- Specs (`src/app/gateway.spec.ts`) fake the producer/Redis; no live infra. Vitest has no decorator metadata, so build controllers with `new`.
