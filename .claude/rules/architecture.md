# Architecture

## Flow (the whole system in one diagram)

```
browser ──REST──> api-gateway ──produce──> kafka: seatlock.commands.v1 (keyed by performanceId)
                                                        │
                                          partition-owning consumer = single writer
                                                        ▼
                                                  seat-writer
                                          (in-memory seat state per partition)
                                                        │ validate → append
                                                        ▼
                                          kafka: seatlock.events.v1
                        ┌───────────────────────┼───────────────────────┐
                        ▼                       ▼                       ▼
                   projector               workflow                realtime-gateway
              (Postgres + Redis)      (saga + timers)          (Socket.io + Redis adapter)
                        │                       │                       │
                        │                  RabbitMQ                  browsers
                        │              (email/SMS/PDF/webhook)
                        ▼
                  read models  <──REST── api-gateway

browser ──events──> telemetry (Go) ──> kafka: seatlock.telemetry.v1 ──> rollups in Postgres
```

## Invariants — breaking one is a bug, not a style choice

1. **Kafka is the only source of truth.** Postgres/Redis are derived. Any read model must be
   droppable and rebuildable from the event log with no data loss.
2. **Single writer per partition.** Only `seat-writer` mutates seat state. It processes its
   partitions' commands strictly serially. No other service writes seat state — ever.
3. **Command/event asymmetry.** Commands (imperative, may be rejected) → `commands.v1`.
   Events (past tense, facts, never rejected) → `events.v1`. Never publish a command as an event.
4. **No synchronous service-to-service calls** except documented gRPC hops
   (`api-gateway` → `telemetry`, `GetBotScore` via grpc-js, 2s deadline — implemented Phase 7). Everything else: events.
5. **Broker clients live only in `libs/messaging`** (TS side; the Go `apps/telemetry` uses franz-go directly, inside its own module). Services depend on that lib, never on
   `@confluentinc/kafka-javascript`, `amqplib` or `ioredis` directly — not even for a type-only
   import. `libs/messaging` re-exports whatever types a caller needs (e.g. `Message`).
6. **Domain has no infrastructure imports.** Aggregates are pure functions over events.
   Nx tags enforce: `type:domain` cannot depend on `type:infra`.
7. **Correlation propagates everywhere.** `correlationId` (request-scoped), `causationId` (the id
   of the message that caused this one), `eventId` (unique per message). Carried in Kafka/AMQP
   headers and in every log line. `./x trace <correlationId>` depends on this being unbroken.
8. **Projections are idempotent.** Every consumer must tolerate the same event twice
   (at-least-once delivery). Use `ON CONFLICT DO UPDATE` keyed by natural key + event version.

## Why single-writer (read before touching seat-writer)

Kafka has no per-key compare-and-append, so `expectedVersion` optimistic concurrency is impossible.
Instead: commands are partitioned by `performanceId`, so all commands for a given seat land in one
partition; the consumer assigned that partition is the only process that can act on those seats;
serial processing inside it makes oversell structurally impossible without any lock.

Costs, accepted deliberately:
- Writes for a partition **pause during rebalance** (deploy, restart, scale).
- Writer must **restore state on partition assignment** before serving (snapshot + replay).
- A hot performance = a hot partition. Partition count sets the write-parallelism ceiling.

## Service boundaries

| Service | Writes | Reads | Never |
|---|---|---|---|
| `api-gateway` | commands topic, `saga-commands.v1` (`StartCheckout`), `waiting-room-commands.v1` (join/leave), `scans.v1` (`POST /gates/:gateId/sync`) | read models (incl. `wr:*` queue state, `order:*`, `gate:*`) | seat state, event topic |
| `seat-writer` | events topic, snapshot topic | commands topic | Postgres, Redis, HTTP |
| `projector` | Postgres, Redis | events topic, `saga.v1` (orders-redis group), `waiting-room.v1` (waiting-room-redis group), `scans.v1` (gate-redis group) | commands, business decisions |
| `workflow` | commands topic, `saga.v1` + `saga-commands.v1`, `waiting-room.v1` + `waiting-room-commands.v1` (tick), RabbitMQ | events topic, `saga.v1` (restore), `saga-commands.v1`, `waiting-room-commands.v1`, `waiting-room.v1` (restore) | seat state directly |
| `realtime-gateway` | Redis (adapter only) | events topic, `waiting-room.v1` | any business logic |
| `telemetry` (Go) | telemetry topic (ingest), Postgres rollup/score/checkpoint tables | telemetry topic (direct partition consume, no group) | domain topics |

`realtime-gateway` holding business logic is the most likely drift. It only translates events → rooms.

Phase 8 boundary deviation (explicit): api-gateway writes `scans.v1`. Scans are device-observed facts (the scanner already decided offline), ingested like telemetry, not commands the gateway decides; no single writer, no host. The gateway validates, wraps in an envelope and produces; the projector folds.
