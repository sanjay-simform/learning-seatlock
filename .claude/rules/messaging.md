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

## Gotchas found by actually running this (not caught by typecheck)

- **Nest's Kafka transport `.toString()`s every message value by default** (its
  `KafkaParser`, unless the first byte is `0x00`). Any consumer using
  `@EventPattern`/`@MessagePattern` over our protobuf envelopes MUST pass
  `options.parser = { keepBinary: true }` in `connectMicroservice(...)` — see
  `apps/projector/src/main.ts`. Without it you get a `DataView`/`ArrayBuffer`
  error at decode time, not a type error.
- **`@confluentinc/kafka-javascript` breaks under webpack** two ways: (1) its
  named CJS exports aren't statically analyzable (object-spread
  `module.exports`), so use `libs/messaging/src/lib/confluent-kafka.ts`'s
  default-import shim, never `import { X } from '@confluentinc/kafka-javascript'`
  directly; (2) even with that fixed, Nx's default webpack `externalDependencies:
  'all'` node-externals scan still misses this package's pnpm symlink layout and
  bundles it anyway, which breaks its native `.node` binding's runtime path
  resolution — every app needs an explicit `externals` entry in its
  `webpack.config.js` (see `apps/seat-writer/webpack.config.js`).
- **TypeORM + webpack**: TypeORM loads its DB driver via a runtime string
  (`PlatformTools.load(type)`), which webpack can't statically bundle. Both
  `typeorm` and its driver package (`pg`) must be explicit webpack externals
  too (see `apps/projector/webpack.config.js`).
- **Pin `@nestjs/microservices`/`@nestjs/websockets`/`@nestjs/platform-socket.io`
  to the exact same major.minor.patch as `@nestjs/core`/`@nestjs/common`** —
  `pnpm add` will happily install a newer major (v12) alongside an older
  `@nestjs/core` (v11), and it fails at runtime (`Cannot find module
  '.../@nestjs/common/internal'`) with no typecheck error.

- **Delayed-message exchange with `x-delayed-type: topic` routes nothing** on RabbitMQ 4.2.9 +
  `rabbitmq_delayed_message_exchange` 4.2.0 — publishes (delayed or not) come back `NO_ROUTE` even
  to exact-match bindings. `direct` and `fanout` work. `WorkQueue` declares `seatlock.delayed` with
  `x-delayed-type: direct` (every binding is an exact routing key, so it's equivalent). Re-probe
  before switching back to `topic` after a broker/plugin upgrade.
- **amqplib 2.x ships its own typings** (`exports.types` → `index.d.ts`); `@types/amqplib` is not
  installed. Named `import { connect } from 'amqplib'` works under native Node ESM and vitest, and
  the projector webpack build bundles it with no warnings (no `externals` entry).

- **Topic retention must be explicit.** `ensureTopics` used to rely on the broker default
  (`retention.ms` = 7d), which silently deleted `seatlock.events.v1`. `topicSpecs()` now sets
  events `-1`, commands `604800000`. It is **create-only**: `@confluentinc/kafka-javascript`
  1.10 has no `alterConfigs`/`incrementalAlterConfigs`/`describeConfigs`, so an existing topic
  keeps its old config. Fix one by hand with `kafka-configs.sh --alter --add-config
  retention.ms=-1` — but not via `docker exec` into `seatlock-kafka-1`: the broker advertises
  `localhost:19092`, which isn't bound inside the container, so the CLI times out there. Run it
  from a host-network client (e.g. a throwaway `--network host` kafka image).
- **A truncated log used to hang replay forever.** With `fromOffset` below the partition's
  log-start offset, librdkafka (no `auto.offset.reset`) resets to END, so `replayPartitionToEnd`
  never reached its target and seat-writer never became READY. It now rejects loudly
  (`fromOffset X < log-start offset Y`) — never falls back to earliest, since restoring from a
  partial log allows oversell. Compaction does not advance log start, so the compacted
  snapshots topic read from 0 is unaffected.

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
