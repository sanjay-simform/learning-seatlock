# Phase 4 — Work queues: hold expiry + notifications

Status: approved design (2026-11-18). Next: written plan → user approval → build.
Scope chosen by user: **A** (full vertical slice), `log` notification driver only.

## Intent

Teach RabbitMQ work-queue patterns (topology, DLX, delayed exchange, retry backoff) via two
real features: hold expiry and notifications. Success = a held seat frees itself after its TTL
through RabbitMQ → Kafka → single-writer, survives a `workflow` restart, and failed notification
tasks retry with backoff then land in a DLQ.

## Non-goals

SMTP/FCM drivers (driver interface added when a second driver exists), `ConfirmReservation`
(Phase 5), Postgres notification log, observability stack.

## 1. Domain and contracts

- `HoldSeats` + optional `ttl_seconds`; `SeatsHeld` + optional `expires_at` (append-only proto
  fields). `HoldSeats` carries `now`; `decide` computes `expires_at = now + ttl` — aggregate stays
  pure (no clock).
- New command `ExpireHold { performanceId, holdId, now }`; new events `HoldExpired { seatIds,
  holdId }` and `HoldExpireRejected { holdId, reason }`.
- `decide(ExpireHold)` frees seats iff the hold exists, matches `holdId`, and `now >= expiresAt`.
  Otherwise `HoldExpireRejected` with reason `HOLD_NOT_FOUND` | `NOT_YET_EXPIRED`. Makes late or
  duplicate delayed messages harmless no-ops; `workflow` needs no knowledge of hold status.
- `apply` handles `HoldExpired` (total, never throws). Snapshots persist per-seat `expires_at`
  (slot already exists). `ExpireHold` goes through the idempotency cache like other commands.
- Projector handles `HoldExpired` as a seat release (Postgres + Redis, idempotent upsert), so the
  realtime gateway pushes the seat back to available.

## 2. RabbitMQ topology (`libs/messaging`)

- amqplib bootstrap declares once at boot: `seatlock.work` (topic), `seatlock.delayed`
  (`x-delayed-message`, underlying topic), `seatlock.dlx` (topic); queues `q.hold.expire`,
  `q.notify.email`, DLQs `q.dlq.<name>`; DLX bindings per `messaging.md`.
- Retry: failed message republished to `seatlock.delayed` with escalating delay (1s, 5s, 30s) and
  `x-retry-count` header; after max attempts → DLX → DLQ with failure reason header (as built:
  `x-last-error`, see Deviations).
- Prefetch default 10, per-queue override, never global.
- `WorkQueueConsumer` primitive (ack / retry / DLQ). Justified: two consumers share it.
- Broker clients stay inside `libs/messaging`; no amqplib import elsewhere. Correlation,
  causation and event ids propagate in AMQP headers (invariant 7).
- `./x dlq`: list and requeue DLQ messages.

## 3. `workflow` service (new, `apps/workflow`)

- Consumes `events.v1` via `EventConsumer`, group `seatlock.workflow.holds`.
- `SeatsHeld` → publish to `seatlock.delayed` with `x-delay = expires_at - now`.
- `q.hold.expire` consumer → produce `ExpireHold` to `commands.v1` (keyed by `performanceId`,
  `now` taken at fire time).
- `SeatsHeld` / `HoldExpired` → enqueue `notify.email`; consumer runs the `log` driver (writes
  one NDJSON line; no credentials; `NOTIFICATION_DRIVER=log` default).
- Stateless: timers live in RabbitMQ; restart loses none. Health on port 3003. Never reads seat
  state, never writes events (boundary table).
- Nx tags `type:app`; own `CLAUDE.md` (<30 lines).

## 4. Infra

`rabbitmq:4-management-alpine` lacks the delayed-message plugin. Add a small Dockerfile on the
pinned base image that installs a pinned plugin `.ez`; Compose builds it for the `queues`
profile. Update `.claude/rules/infra.md` pins and `.env.example` (`RABBITMQ_URL`,
`NOTIFICATION_DRIVER`). Rejected: TTL+DLX chaining (head-of-line blocking, weaker lesson).

## 5. Verification

- Aggregate specs (`libs/domain`): every `ExpireHold` path — expired, not yet expired, wrong
  `holdId`, no hold, duplicate after expiry; `apply(HoldExpired)`; snapshot round-trip with
  `expires_at`.
- Integration (`apps/workflow/test`, live Compose infra, `TEST_RUN_ID`-prefixed names, polling
  not sleeping): hold with 2s TTL → polls until seat released and projection updated; kill
  `workflow` mid-wait → expiry still fires.
- Retry/DLQ integration: consumer fails N times → message in DLQ with correct headers and
  retry count.
- `buf breaking` and `./x check` before every commit. No verification claim without running it.
- Update `CLAUDE.md` STATE, `roadmap.md`, `messaging.md`, `infra.md` at phase boundary.

## Risks / open items

- Delay-plugin download at image build time (pin version + checksum).
- Clock: `now` on `ExpireHold` comes from `workflow`, which also arms the timer on its own clock,
  so api-gateway/workflow skew cancels out; `NOT_YET_EXPIRED` needs the workflow clock to step
  backwards, a different workflow instance with a lagging clock, or early broker delivery.
  Mitigation: `workflow` sets delay slightly past `expires_at`
  (small fixed margin); a rejected expiry is logged, not retried, since the hold stays held until
  a later trigger — decide in the plan whether to re-arm once.

## Deviations from this design (as built)

- **ExpireHold is not in the idempotency cache.** Section 1 said it would be. The cache key
  extraction is `HoldSeats`-only; it is unnecessary because `decide` is already idempotent: a
  duplicate `ExpireHold` yields `HoldExpireRejected(HOLD_NOT_FOUND)`.
- **Timer margin decided:** delay = `max(0, expiresAtMs - now) + 1000ms`. A `NOT_YET_EXPIRED`
  rejection is NOT re-armed (resolves the open item above); `workflow` logs it as a `warn` line
  when the `HoldExpireRejected` event comes back on `events.v1` (its only visible trace).
- **DLQ failure reason = `x-last-error` header** (handler error message, <= 500 chars). Each retry
  republish carries the previous attempt's error; on exhaustion `WorkQueue` publishes the message
  to the DLX itself with the final error and acks it, because a nack cannot add headers. Such dead
  letters carry no `x-death` (only the nack fallback, used if that DLX publish fails, does).
- **Delayed exchange `x-delayed-type: direct`, not `topic`.** With `topic`, RabbitMQ 4.2.9 + delayed
  plugin 4.2.0 delivers nothing (reproduced `NO_ROUTE` on RabbitMQ 4.2.9 + plugin 4.2.0). All bindings are exact
  routing keys, so `direct` is equivalent.
- **Image pinned `rabbitmq:4.2.9-management-alpine` + plugin 4.2.0** (sha256-verified); the plugin has
  no 4.3/4.4 release, so the base was pinned to the matching 4.2.x minor.
