# Messaging

## Kafka vs RabbitMQ — which goes where

| Use | Broker | Why |
|---|---|---|
| Commands, domain events, telemetry | Kafka | ordered, replayable, partitioned, source of truth |
| Email / SMS / push / PDF / organizer webhooks | RabbitMQ | per-message ack, retry backoff, DLQ, prefetch backpressure |
| Delayed work (hold expiry retry, backoff) | RabbitMQ | delayed-message exchange |

Rule: if losing it is unacceptable and order matters → Kafka. If it's a *task* that can be retried
independently → RabbitMQ.

## Topic naming

`seatlock.<kind>.v<n>` — `kind` ∈ `commands` | `events` | `snapshots` | `telemetry`.
Version in the topic name; a breaking schema change means a new topic, never a mutated one.

| Topic | Key | Partitions | Retention |
|---|---|---|---|
| `seatlock.commands.v1` | `performanceId` | 6 (dev) | 7d |
| `seatlock.events.v1` | `performanceId` | 6 (dev) | infinite (source of truth) |
| `seatlock.snapshots.v1` | `performanceId:partition` | 6 (dev) | **compacted** |
| `seatlock.telemetry.v1` | `sessionId` | 3 (dev) | 1h |

Partition count must match across `commands`/`events`/`snapshots` — the writer's state is
per-partition, so a mismatch silently corrupts recovery.

## Message envelope (protobuf, `libs/contracts`)

Every message: `eventId` (uuidv7), `correlationId`, `causationId`, `occurredAt`, `type`, `payload`.
uuidv7 so ids sort by time — makes log tracing readable without a timestamp join.

Kafka headers mirror `eventId` / `correlationId` / `causationId` as strings so a consumer can
route and log without deserializing the payload.

## Consumer rules

- **Manual offset commit only** in `seat-writer` (commit after state mutation + event append).
  Nest transport consumers may auto-commit; they are idempotent so redelivery is safe.
- Every consumer group name: `seatlock.<service>.<purpose>` — e.g. `seatlock.projector.seatmap`.
  One group per projection, so projections can be reset independently.
- Never share a consumer group between two projections. Resetting one would break the other.

## RabbitMQ topology

Declared once at boot by an amqplib bootstrap in `libs/messaging` (Nest's RMQ transport cannot
declare exchanges/DLX). Nest `@EventPattern` consumers then bind to the pre-declared queues.

```
seatlock.work (topic exchange)
  ├─ notify.email      → q.notify.email      (dlx → seatlock.dlx)
  ├─ notify.push       → q.notify.push       (dlx → seatlock.dlx)
  ├─ ticket.issue      → q.ticket.issue      (dlx → seatlock.dlx)
  └─ webhook.deliver   → q.webhook.deliver   (dlx → seatlock.dlx)
seatlock.delayed (x-delayed-message) → retries with backoff
seatlock.dlx (topic) → q.dlq.<name>  — inspect with ./x dlq
```

`prefetch` is the backpressure knob. Default 10. Tune per queue, never globally.
