# Phase 5 — Saga: payments + refunds

Status: design, decided by Claude on the user's "go with the recommended approach" (2026-11-18);
user opted out of the question round. Calls marked **[call]** are mine, not agreed — correct freely.
Next: plan (`docs/superpowers/plans/2026-11-18-phase5-saga.md`) → build.

## Intent

Learn a hand-rolled, event-sourced saga (decision 17): a buyer turns a hold into a paid, confirmed
reservation across three independent systems (seat-writer, a payment provider, notifications), and every
failure leaves a consistent outcome via compensation. Success = each failure scenario below ends in a
terminal, explainable order state, proven by tests against live infra, with the seat never oversold and
the buyer never charged for a seat they don't hold.

## Goals

- `POST /performances/:id/orders` turns a live hold into a charge, then a confirmed reservation.
- Mock PSP that misbehaves on demand: decline, transient 5xx, no-answer (unknown outcome), slow success,
  duplicate result delivery.
- Compensation: payment succeeded but hold lost → refund. Unknown payment outcome → retry same idempotency key,
  then refund-if-charged. Refund failure → retry/backoff → DLQ.
- Mass refund: organizer cancels a performance → every paid/confirmed order is refunded, rate-limited by queue prefetch.
- Resolve parked item (B) (`holdId` doubles as idempotency key) and (C) (`::` in `performanceId`).

## Non-goals / anti-goals

Real PSP, card data (a mock *token string* selects behaviour), web checkout UI, tax/fees, partial refunds,
SMTP/FCM, saga snapshots. Anti-goal: a design where a retry or redelivery can double-charge or double-refund.

## Decisions

1. **Order saga = pure machine** `{initial, decide, apply}` in `libs/domain/src/lib/checkout/`, state keyed by
   `orderId`, tested with the existing `specFor` helper. Hosted by `apps/workflow` (it becomes stateful —
   its CLAUDE.md "stateless" claim is updated). **[call]**
2. **Own logs, not seat-writer's.** Saga facts go to a new `seatlock.saga.v1` (key `performanceId`, 6 partitions,
   infinite retention); saga inputs that are not seat facts go to `seatlock.saga-commands.v1` (same key/partitions):
   `StartCheckout` (api-gateway), `PaymentResult`/`RefundResult` (PSP adapter), `PaymentTimeoutElapsed` (timer).
   Seat facts (`SeatsHeld`, `ReservationConfirmed`, `HoldExpired`, `PerformanceCancelled`) come from `events.v1`. **[call]**
3. **Single writer for the saga**: one `workflow` consumer joined to `events.v1` + `saga-commands.v1` in one group
   (range assignor co-partitions same-count topics), serialised by one in-process chain, restore-on-assignment by
   replaying `saga.v1` from 0 (no snapshots — Phase 2 rule: don't add early; add when replay time hurts).
   PSP results re-enter via Kafka (not handled where RabbitMQ delivers them) so the partition owner decides. **[call]**
4. **Effects after facts.** `decide` → append saga events → *then* perform effects (RabbitMQ `payment.charge` /
   `payment.refund` tasks, seat commands). On restore, effects for every order awaiting a response are re-emitted.
   Safe because every effect is idempotent downstream: PSP dedupes on `paymentId = orderId` and
   `refundId = orderId:refund`; `ConfirmReservation` is idempotent in `decide`.
5. **Seat side gains** `ConfirmReservation → ReservationConfirmed` (HELD→SOLD, same `holdId`; a repeat for an already
   SOLD-by-that-hold seat re-emits the event), `HoldConfirmRejected` (`HOLD_NOT_FOUND`), and
   `CancelPerformance → PerformanceCancelled` (every seat → terminal `CANCELLED`; later holds rejected
   `SEAT_NOT_AVAILABLE`). Snapshot/Redis/Postgres projections learn `SOLD`/`CANCELLED`. **[call]**
6. **Mock PSP** = a RabbitMQ consumer module inside `workflow` (`payment.charge`, `payment.refund` on `WorkQueue`;
   no new service — 6-service rule). Behaviour chosen by token: `tok_ok`, `tok_decline`, `tok_flaky` (2×throw then ok →
   exercises WorkQueue retry), `tok_timeout` (never answers), `tok_slow` (answers after the hold TTL), `tok_dup`
   (result emitted twice). In-memory idempotency map (resets on restart — ponytail: it's a mock). **[call]**
7. **Timeouts** via the delayed exchange (new routing key `payment.timeout`), like hold expiry. 3 charge attempts
   then `PaymentUnknown` → refund-if-charged (PSP answers `NOT_CHARGED` → terminal `FAILED`). **[call]**
8. **(B) fix**: api-gateway mints `holdId` (uuidv7) and returns it; request `holdId` removed; optional
   `Idempotency-Key` header becomes `HoldSeats.idempotency_key` (field 4 already exists). Writer's cache keys on that
   field only. Web client updated. **[call]**
9. **Read model**: projector consumes `saga.v1` in its own group → Redis `order:<id>` hash; `GET /orders/:id` reads it.
   **[call]**

## Order states

`PENDING_PAYMENT → PAID → CONFIRMED` (happy). Branches: `PAYMENT_FAILED` (terminal; hold left to expire),
`PAID → REFUNDING → REFUNDED` (hold lost, or performance cancelled), `CONFIRMED → REFUNDING → REFUNDED`
(cancellation), `REFUND_STUCK` (after exhausted retries; `./x dlq`). Late events in a terminal state are no-ops.

## Approaches considered

- **A. Saga as a second aggregate inside seat-writer** — atomic with seat state, but puts PSP orchestration and
  effects in the single-writer hot path and breaks "seat-writer never does HTTP/queues". Rejected.
- **B. Choreography only** (services react to each other's events) — rejected by decision 17.
- **C. Own logs + process manager in `workflow` (chosen)** — reuses `PartitionedCommandConsumer`/`replayPartitionToEnd`;
  cost is two new topics and a stateful `workflow`.

## Left to the builder

Proto field numbering (append-only), exact queue names beyond `payment.charge|refund|timeout`, retry counts,
Redis key layout, `./x` additions (`./x orders` optional).
