# api-gateway

REST + OpenAPI (`/api`, docs `/api/docs`). Produces commands to Kafka; reads Redis read models. Never touches seat state.

## Routes
- `GET  /performances` -> `{performances:[{performanceId,total,available,held,sold,cancelled}]}` (Redis SCAN `seatmap:*`, capped 500; web home page; no holdId)
- `GET  /performances/:id/seatmap` — Redis seat map, **without holdId** (`publicSeatMap`)
- `POST /performances/:id/holds {seatIds}` -> 202 `{correlationId, holdId}`
- `POST /performances/:id/orders {holdId, paymentToken, amountCents}` -> 202 `{orderId, correlationId}`; hold NOT checked here (saga fails/refunds a bad hold)
- `POST /performances/:id/cancel` -> `CancelPerformance` (unauthenticated by design until admin auth lands)
- `POST /performances/:id/queue` -> 202 `{ticketId, correlationId}` (server-minted ticketId; `JoinQueue` to `waiting-room-commands.v1`)
- `GET  /performances/:id/queue/:ticketId` -> `{ticketId, status, position?, admittedUntilMs?, admissionToken?}` from Redis (`wr:ticket:*`, `wr:*:queue` ZRANK+1 while WAITING); 404 unknown; `admissionToken` only while ADMITTED + unexpired and the gate is enabled (no secret otherwise)
- `DELETE /performances/:id/queue/:ticketId` -> 202 `LeaveQueue`
- `GET  /sessions/:sessionId/bot-score` -> `{sessionId, score, reasons, windowStartMs}` via gRPC to telemetry (`TELEMETRY_GRPC_URL`, default `127.0.0.1:50051`, 2s deadline; the one documented sync hop). 404 `found=false`; 503 UNAVAILABLE/deadline; 400 INVALID_ARGUMENT; 502 other. **Unauthenticated** (no admin auth yet). Client = `@grpc/grpc-js` + generated `@seatlock/contracts` descriptor (no proto-loader); channel is lazy, gateway boots with telemetry down.
- `GET  /orders/:orderId` -> Redis hash `order:<id>` (status, performanceId, holdId, updatedAtMs; projector-written); 404 if empty
- Gate routes (only when `GATES_ENABLED=true`; otherwise controllers are unregistered -> 404):
  - `GET  /orders/:orderId/tickets` -> `{tickets:[{ticketId,seatId,credential}]}`; 404 unknown, 409 unless status exactly `CONFIRMED` and the order is not in `order:perf:<pid>:revoked`. NOT gate-key protected (buyer route, capability = orderId). ticketId = `${orderId}:${seatId}`.
  - `GET  /gates/public-key` -> `{publicKeyPem}`; `GET /performances/:id/gate-manifest` -> `{revoked:ticketId[], generatedAtMs, truncated}` (revoked orders sorted, seatIds read in pipelined chunks of 500, capped at 50000 ids: past the cap the rest are omitted and `truncated=true`; orders with missing/invalid seatIds skipped).
  - `POST /gates/:gateId/sync {performanceId, scans[1..500]}` -> 202 `{accepted, manifest}`. Scan = `{deviceSeq int>=1, scannedAtMs int within 30d of now, outcome ACCEPTED|REJECTED_INVALID|REJECTED_REVOKED|REJECTED_DUPLICATE_LOCAL, ticketId}`. ticketId = two SAFE_ID parts joined by one `:`; `REJECTED_INVALID` must send `''` and gets `invalid:${gateId}-${deviceSeq}`. Any bad item -> 400, nothing produced (all validation precedes the first produce; `scan-input.ts`). Produced sequentially to `seatlock.scans.v1` (`sendScan`).
  - `GET /performances/:id/gate-report` -> `{entered, duplicates:[{ticketId,entryCount,first:{gateId,deviceSeq,scannedAtMs}}], scannedAfterRevocation:[ticketId], rejected:{REJECTED_INVALID,REJECTED_REVOKED,REJECTED_DUPLICATE_LOCAL}, truncated}`; all derived at read time from the projector's `gate:<perf>:*` keys (no stored counters). `scannedAfterRevocation` = entered tickets whose orderId (`ticketId.split(':')[0]`) is in `order:perf:<pid>:revoked`; entered/duplicate scans capped at 50000 (`truncated=true`).
  - public-key/manifest/sync/gate-report need `X-Gate-Key` == `GATE_SYNC_KEY` (sha256 both, `timingSafeEqual`) else 401.

## Rules
- holdId is server-minted (never accepted in the body). Optional `Idempotency-Key` header (1..200 chars): holdId = `hold-`+sha256(`perf:key`)[0..32]; no header: uuidv7. The wire idempotency_key is always the holdId (scoped, so no cross-client/performance collision); a retry returns the same holdId and seat-writer drops the dupe.
- **holdId is the checkout capability** until auth exists: whoever knows it can `POST /orders` for that hold. So it is never public — stripped from the seatmap response and from realtime-gateway's snapshot/deltas (`publicSeatMap`/`publicSeatDeltas` in `libs/seat-map-codec`); only the client that made the hold learns it, from its own `POST /holds`. Redis/Postgres projections keep it. Two clients choosing the same `Idempotency-Key` for the same performance share one derived holdId — by design of client-chosen keys (the key is the client's secret).
- `amountCents` is client-chosen and never checked against a price (no price catalog yet, only `priceTierId`). Known gap.
- Parked (item B): a retry with the same Idempotency-Key AFTER the hold expired is dropped by the writer's idempotency cache, or accepted after a restore from an older snapshot (cache not rebuilt from replay). Known, tracked.
- **Admission gate**: `WAITING_ROOM_ENABLED` (`true`/`false`, default false; else startup error). When true, `ADMISSION_SECRET` (>= 32 chars, never logged/echoed) is required and `POST /holds` needs `X-Admission-Token` = `${ticketId}.${untilMs}.${hmacSha256Hex(secret, performanceId.ticketId.untilMs)}` valid for that performance and unexpired (`untilMs > now`), else 401. Disabled: holds unchanged, no header. `admission-token.ts` (node:crypto, timingSafeEqual, verify never throws). Gate is injected via the `ADMISSION_GATE` token (`readAdmissionGate(process.env)` in `app.module.ts`).
- Every `:id`/`:orderId` goes through `ParseSafeIdPipe` (`^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$`; no `::`) -> 400.
- **Gates**: `GATES_ENABLED` (`true`/`false`, default false; else startup error). When true `GATE_SYNC_KEY` (>= 32 chars) and `TICKET_SIGNING_KEY` (Ed25519 PKCS8 PEM or base64 of it) are required; never logged/echoed. `gate-key.ts` (`readGatesConfig`, `requireGateKey`) injected via `GATES_CONFIG`; `GateQueryService` (Redis via `GATE_REDIS`) only exists when enabled. Scan envelopes omit causationId, so it defaults to the envelope's own eventId (device facts). The gate key is shared and not bound to gateId: any key holder can sync as any gate (accepted).
- `CommandProducerService`: `send()` -> `seatlock.commands.v1`, `sendSagaCommand()` -> `seatlock.saga-commands.v1`, `sendWaitingRoomCommand()` -> `seatlock.waiting-room-commands.v1`, `sendScan()` -> `seatlock.scans.v1`; all key=performanceId with explicit `partitionForKey` (mandatory).

## Test overrides
`API_GATEWAY_SCANS_TOPIC` (default `seatlock.scans.v1`): run-scoped scans topic for e2e (`apps/projector/test/gate-reconcile.e2e.spec.ts`); the spec creates it (6 partitions), `ensureTopics` does not.

## Gotchas
- Specs (`src/app/gateway.spec.ts`) fake the producer/Redis; no live infra. Vitest has no decorator metadata, so build controllers with `new`.
