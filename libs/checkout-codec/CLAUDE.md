# libs/checkout-codec

Adapter (type:infra) between the checkout saga's domain types (`@seatlock/domain`) and the protobuf
wire types (`saga.proto`). Mirrors `seat-map-codec`.

- Topics: `seatlock.saga-commands.v1` (inputs, `encodeSagaCommand`/`decodeSagaCommand`) and
  `seatlock.saga.v1` (facts, `encodeSagaEvent`/`decodeSagaEvent`). Kafka key = performanceId
  (`keyForSagaCommand`/`keyForSagaEvent`).
- Queues: PSP tasks `payment.charge` / `payment.refund` (`encode/decodeChargeTask`, `...RefundTask`).
- Boundaries: no broker clients; envelopes via `@seatlock/messaging` helpers only.

Key files: `lib/commands.ts`, `lib/events.ts`, `lib/tasks.ts`, `lib/ids.ts`, `lib/keys.ts`.

Policy (throw vs undefined):
- `undefined` ONLY for an unknown envelope type (forward compat).
- A KNOWN type with an unknown/empty outcome or reason THROWS `SagaCodecError`. proto3 decodes a
  missing string as "" and the saga replays saga.v1 on restore -- dropping it silently strands money.

Ids: `paymentIdFor(orderId)` = orderId; `refundIdFor(orderId, reason)` = `${orderId}:refund:${reason}`
(PSP refund idempotency key). Single source -- never build these inline.

Gotcha: domain results/timeouts carry no performanceId; `SagaCommand` adds it for the key.
