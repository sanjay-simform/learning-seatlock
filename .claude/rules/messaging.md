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
| `seatlock.telemetry.v1` | `sessionId` | 3 (dev) | 1h — created by the Go ingest's `EnsureTopic` (create-only), not `libs/messaging` `topicSpecs`; written only by `apps/telemetry` |
| `seatlock.saga.v1` | `performanceId` | 6 (dev) | infinite — checkout saga facts (workflow-written, decision-group headers) |
| `seatlock.saga-commands.v1` | `performanceId` | 6 (dev) | 7d — saga inputs (`StartCheckout`, PSP/timeout results, `RefundGaveUp`); `CancelPerformance` goes to `commands.v1` (seat-writer) |
| `seatlock.waiting-room-commands.v1` | `performanceId` | 6 (dev) | 7d — waiting-room inputs (`JoinQueue`, `LeaveQueue` from api-gateway; `AdmitTick` from the workflow host's own timer) |
| `seatlock.waiting-room.v1` | `performanceId` | 6 (dev) | infinite — waiting-room facts (`QueueJoined`, `TicketAdmitted`, `TicketLeft`, `AdmissionExpired`; workflow-written, restore source) |
| `seatlock.scans.v1` | `performanceId` | 6 (dev) | infinite — gate scan facts (`TicketScanned`, Phase 8); written by api-gateway (`POST /gates/:gateId/sync`), read by projector group `seatlock.projector.gate-redis` |

Retention above is what `ensureTopics` (`libs/messaging`) sets at creation: events `retention.ms=-1`,
commands 7d explicit, snapshots `cleanup.policy=compact` + `segment.ms=300000` + `min.cleanable.dirty.ratio=0.1` (compaction only cleans CLOSED segments; the 1GB/7d default left one huge active segment full of superseded snapshots, restore read all of it). It cannot alter an existing topic (the
client has no `alterConfigs`), so a topic created earlier with broker defaults must be recreated.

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

- **librdkafka's default `session.timeout.ms` is 45s** (kafkajs/Nest transport: 30s). A crashed
  member holds its partitions that long — seat-writer was not READY for ~45s after a SIGKILL.
  Every group consumer in `libs/messaging` sets `'session.timeout.ms': 6_000` (broker minimum);
  set it on any new one. (realtime-gateway's Nest transport still uses kafkajs's 30s default.) Safe for the
  writer's slow restore: heartbeats and polling run on librdkafka/native threads, not the JS
  loop (`partitioned-command-consumer.integration.spec.ts`).
- **Apps must handle SIGTERM/SIGINT so the member leaves the group** — without it the process
  dies as a member and lingers a full session. Nest apps: `app.enableShutdownHooks(['SIGTERM',
  'SIGINT'], { useProcessExit: true })` (without `useProcessExit` Nest re-raises the signal
  instead of exiting 0). `PartitionedCommandConsumer.stop()`: librdkafka's close delivers the
  revoke and blocks until we unassign, so the revoke-time snapshot completes before disconnect
  returns — never skip that revoke while stopping, close then never finishes.
- **Nest's Kafka transport appends `-server` to `groupId`**: realtime-gateway's group is
  `seatlock.realtime-gateway.seatmap-server`.
- **Never disconnect a flowing-mode consumer from its own `'data'` handler** while the partition
  is being appended to: `disconnect()` never called back. `replayPartitionToEnd` uses batch
  `consume(n, cb)` bounded by the target watermark instead.

- **Multi-topic `PartitionedCommandConsumer` (`topics: [...]`) owns partition NUMBERS.** Under the
  eager `range` assignor (now set explicitly — librdkafka's default is `range,roundrobin`) one
  assign/revoke callback carries every topic's partitions in one batch, and partition p of
  same-count topics goes to one member. So restore/revoke dedupe by number. Proven live (two
  topics, two members); a per-(topic,partition) restore fails that spec. Never switch this group
  to `cooperative-sticky` without incremental assign handling.
- **`PartitionedCommandConsumer` rebalance rules** (unit-proven with a faked librdkafka,
  `partitioned-command-consumer.spec.ts`): a revoke waits for any in-flight restore (which then
  never `assign()`s, because its generation is stale) and for the in-flight handler before
  `onPartitionsRevoked`. Queued messages are skipped via a `serving` flag that the revoke callback
  clears synchronously. `pump()` awaits the chain before each `consume()`, so at most one batch is
  in memory. Never stamp batches with a generation counter that ASSIGN also bumps: a `consume()`
  issued before the ASSIGN callback legitimately returns post-`assign()` messages, and dropping
  them loses them until the next rebalance (found live). Multi-topic `start()` throws if the
  topics' partition counts differ.

- **Kafka transactions do not work on the Compose broker.** The broker advertises
  `PLAINTEXT://localhost:19092` and also uses it for inter-broker traffic; 19092 is not bound inside
  the container, so the transaction coordinator cannot reach itself and every transactional produce
  returns `NOT_ENOUGH_REPLICAS` (spike: `.superpowers/sdd/2026-11-18-phase5-saga/task-7-report.md`;
  the library itself supports transactions). Fix would be a separate inter-broker listener in
  `docker-compose.yml` — not done. Hence the saga's decision-group headers and no producer fencing.
- **Every `saga.v1` / `saga-commands.v1` produce MUST pass an explicit partition** (`partitionForKey`),
  as for commands/events. The saga producer has no `enable.idempotence`: a producer retry can duplicate
  a fact, which is safe only because saga `apply` sets state and never accumulates — keep it that way.
- **Saga decision groups**: each fact of one decision carries headers `x-saga-group-index` / `x-saga-group-total`
  (causationId = the input's eventId). Restore folds only complete contiguous groups; a missing/invalid
  header is a fatal restore failure.
- **Decode policy (`checkout-codec`)**: unknown envelope type -> `undefined` (forward compat); a known type
  with an unknown/empty outcome or reason throws `SagaCodecError`, which saga host and projector treat as fatal, never skip.
- **Saga consumer caveats** (on top of the two `PartitionedCommandConsumer` gotchas above): `serving` is one
  global flag, not per partition; `max.poll.interval.ms` (300s) bounds one batch's handling, and a member
  evicted mid-handler can be a zombie (no producer fencing); a revoke waits for the whole restore, and saga
  restore is replay-from-0 with no snapshots, so it must stay well under that 300s.
- **Phase 8 rollout order.** Deploy the projector BEFORE workflow: an old projector ignores `OrderConfirmed.seat_ids`, so orders confirmed in between have no `seatIds` in the order hash and get no tickets until `orders-redis` is rebuilt. api-gateway gate routes need no ordering (`EventConsumer` reads `scans.v1` from earliest).
- **Phase 5 rollout order and rollback.** A pre-Phase-5 seat-writer does not know `ConfirmReservation` /
  `CancelPerformance`: it logs `unrecognized command type, skipping` and commits the offset, so the command
  is lost. Deploy seat-writer BEFORE workflow and api-gateway. Rolling seat-writer BACK past Phase 5 is
  unsafe: the old replay skips `ReservationConfirmed` / `PerformanceCancelled`, so SOLD seats come back as
  HELD, expire and can be resold (oversell). Do not roll it back without restoring from a snapshot taken
  after the new statuses are handled, or re-seeding.

- **Waiting-room consumer groups**: `seatlock.workflow.waiting-room` (`PartitionedCommandConsumer` over waiting-room-commands.v1; restore replays waiting-room.v1),
  `seatlock.projector.waiting-room-redis` (waiting-room.v1 -> `wr:*`), and realtime-gateway's existing `seatlock.realtime-gateway.seatmap-server`
  now also subscribes waiting-room.v1 (one group, both topics; `fromBeginning: true`, so a group reset replays every fact as pushes; realtime-gateway runs
  `ensureTopics` at startup, so start order no longer matters).
- **No decision-group headers on waiting-room facts** (unlike saga): every fact is an independently valid transition, so a crash mid-append
  leaves a consistent prefix and the redelivered command is re-decided from the folded state.
- **Tick = host-local interval, not a Kafka input source.** The host sends `AdmitTick` per active performance to its OWN commands topic (the
  owned partition number) so it is serialized with joins/leaves by the partition owner. `nowMs` is stamped at send time; the host handles it as `max(nowMs, Date.now())`. Every
  waiting-room-commands/waiting-room produce MUST pass an explicit partition; no producer idempotence/fencing (apply is set-not-accumulate).

- **Telemetry has NO consumer group.** `apps/telemetry` consumes partitions directly from `telemetry_progress(partition, resume_offset, closed_before_ms)`, written in the same Postgres tx as the rollups/scores, so `./x lag` cannot see it. Single instance, no fencing.
- **Go producer (franz-go 1.19.5) defaults differ from librdkafka**: idempotent, snappy, linger 0 (librdkafka: not idempotent, no compression, `linger.ms` 5). Neither side sets them; it matters when comparing Go vs Node throughput. Every telemetry produce passes an explicit partition: FNV-1a parity with TS `partitionForKey`, golden vectors shared in `libs/messaging/src/lib/partition-key.golden.json` (tested on both sides).
- Ingest envelopes set `causationId` = `eventId` (no cause upstream of the browser event).
- **Go deps/toolchain**: Go 1.24.5; pgx >= 5.13 / kadm >= 1.20 need Go 1.25+ and `GOTOOLCHAIN=auto` silently rewrites `go.mod`. Deps are pinned; use `GOTOOLCHAIN=local` for `go get` (see `apps/telemetry/CLAUDE.md`).

- **Gate scans (Phase 8)**: `scans.v1` produce passes an explicit partition (`partitionForKey(performanceId)`); no producer idempotence/fencing, safe because the fold is commutative and idempotent on `(gateId, deviceSeq)`. Envelope `causationId` is optional via `PackMeta` (a scan has no upstream cause; `EnvelopeMeta` stays required for everything else) and defaults to its own `eventId`. api-gateway calls `ensureTopics` at startup (unconditional, so a broker outage now fails boot); `scans.v1` is create-only like the rest. Test-only overrides: `API_GATEWAY_SCANS_TOPIC`, `PROJECTOR_SCANS_TOPIC`, `PROJECTOR_GATE_GROUP_PURPOSE`.

- **`PartitionedCommandConsumer` coalesces offset commits** (latest offset per partition, flushed 200ms after the first pending one; `commitSync` on revoke and `stop()`). One commit per command overran the single-node group coordinator at ~100 commits/s: commit RTT grew from 6ms to 15s, heartbeats (same coordinator) timed out the 6s session and the member rejoined every ~60s, re-restoring all partitions each time (found with librdkafka `debug=cgrp,consumer,protocol`). A crash now redelivers up to ~200ms of handled commands; handlers must be idempotent (they are). `EventConsumer` (projectors) uses the same shared `OffsetCommitter` and, unlike its first version, consumes ONE batch at a time (flowing mode with an unbounded promise chain had no backpressure: a 455k-event backlog buffered in memory, 3.7GB RSS, `JavaScript heap out of memory`, and the Nx serve wrapper then leaves the service dead without restarting it).
- **Kafka `message.max.bytes` is 8MB** (docker-compose `KAFKA_MESSAGE_MAX_BYTES`, `KafkaProducer` default `message.max.bytes`): a 50k-seat `SeedPerformance` is ~1.7MB. Postgres bind-parameter limit (65535) is why `seat-projection.repository` chunks by 5000.

## Consumer rules

- **Manual offset commit only** in `seat-writer` (commit after state mutation + event append).
  Nest transport consumers may auto-commit; they are idempotent so redelivery is safe.
- Every consumer group name: `seatlock.<service>.<purpose>` — e.g. `seatlock.projector.seatmap`.
  One group per projection, so projections can be reset independently.
- Never share a consumer group between two projections. Resetting one would break the other.

## RabbitMQ topology

Declared idempotently by `WorkQueue.connect(queues)` (amqplib, `libs/messaging`; Nest's RMQ
transport cannot declare exchanges/DLX). Implemented queues: `hold.expire`, `notify.email`, `payment.charge`, `payment.refund`, `payment.timeout` (each with its DLQ).
Planned (later phases, not built): `notify.push`, `ticket.issue`, `webhook.deliver`.

```
seatlock.work    (topic)                  key <k> -> q.<k>
seatlock.delayed (x-delayed-message, x-delayed-type direct)   key <k> -> q.<k>
seatlock.dlx     (topic)                  key dlq.<k> -> q.dlq.<k>
q.<k> : durable, x-dead-letter-exchange=seatlock.dlx, x-dead-letter-routing-key=dlq.<k>
```

- Retry: a failing handler republishes the message to `seatlock.delayed` with `x-delay` from
  `RETRY_DELAYS_MS = [1000, 5000, 30000]`, header `x-retry-count` + 1 and `x-last-error` (that
  failure's message, <= 500 chars), then acks the original. Once the delays are exhausted
  `WorkQueue` publishes it to `seatlock.dlx` (key `dlq.<k>`) itself with the final failure in
  `x-last-error`, then acks — a nack cannot add headers. These dead letters have no `x-death`;
  only the fallback (that DLX publish failing -> `nack(requeue=false)`) produces one.
- Handlers run inside `runWithCorrelation(envelope.correlationId, envelope.eventId)`, so their
  log lines carry the ids. Handler/channel failures are logged via pino (`logs/work-queue.jsonl`);
  only the fatal line goes to stderr.
- `messageId` is preserved across retries and requeue.
- `WORK_QUEUE_PREFIX` is test-only: prefixes every exchange/queue so integration runs are isolated
  and `destroyTopologyAndClose()` is a prefix-scoped drop. Production names are unprefixed.
- Inspect/requeue dead letters with `./x dlq` (real DLQ depth, then the first 20 per queue:
  messageId, retries, `x-last-error` — or the `x-death` reason when absent) and
  `./x dlq requeue <hold.expire|notify.email|payment.charge|payment.refund|payment.timeout>` (resets retry count, republishes to
  `seatlock.work`, prints the count).
- A closed publish/consumer channel or connection is fatal (`process.exit(1)`), not retried.

- `WorkQueue.consume` takes an optional `onDeadLetter` hook, called after a successful DLX publish
  (retried 3x, 200ms backoff; on exhaustion logged, message acked, stays in the DLQ). `payment.refund` uses it
  to send `RefundGaveUp` to saga-commands.v1 -> `RefundStuck`.

`prefetch` is the backpressure knob. Default 10. Tune per queue, never globally.
