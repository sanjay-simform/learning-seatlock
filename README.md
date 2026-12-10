# seatlock

Event-driven reserved-seat ticketing platform — a **learning project** for real-time and
event-driven architecture. Kafka is the event store (single writer per partition), with CQRS read
models, hand-rolled sagas, a waiting room, Socket.io fan-out, RabbitMQ work queues, and a Go
telemetry pipeline. Nx monorepo: NestJS services, one Go service, Next.js frontend.
Everything is self-hosted and open source; it runs on ~6GB RAM.

## Status

Phases 1–8 of 9 built (thin slice, write hardening, projections, work queues, checkout saga,
waiting room, telemetry, gate scanning). Next: Phase 9 (scale + chaos). Details: `.claude/rules/roadmap.md`.

## Services

| Service | Role |
|---|---|
| `api-gateway` | REST, command dispatch to Kafka, read-model queries |
| `seat-writer` | Single-writer command processor, in-memory state, snapshots |
| `projector` | Read models: Postgres + Redis (independent consumer groups) |
| `workflow` | Hold expiry timers, checkout saga, waiting-room host |
| `realtime-gateway` | Socket.io + Redis adapter, events to browsers |
| `telemetry` (Go) | Event firehose ingest, windowed rollups, bot scores, gRPC query |
| `web` | Next.js seat map |

## Prerequisites

Node 24, pnpm, Docker Compose, Go 1.24 (telemetry only; use `GOTOOLCHAIN=local`).
Optional: `ripwire` (used by `./x map` / `./x find`).

## Run locally

Host ports are non-standard (Kafka 19092, Postgres 15432, Redis 16379). Apps default to these
when env vars are unset; `.env.example` documents every variable (export to override — `.env` is
not auto-loaded).

```bash
pnpm install
docker compose --profile infra --profile queues up -d   # kafka, postgres, redis, rabbitmq

pnpm nx run-many -t serve -p @seatlock/seat-writer,@seatlock/projector,@seatlock/api-gateway
pnpm exec tsx tools/scripts/src/seed-performance.ts perf-1   # publish a seat catalog (as the web page documents)
```

Other services: `@seatlock/workflow`, `@seatlock/realtime-gateway`, `@seatlock/web`,
`@seatlock/telemetry`. Do not run everything at once on a 6GB machine.

## Dev CLI

```bash
./x help          # all commands
./x map           # architecture map (ripwire)
./x check         # lint + typecheck + tests on affected projects
./x lag           # consumer-group lag
./x dlq           # RabbitMQ dead letters
```

`./x check` includes live integration and e2e specs: it needs the `infra` and `queues`
profiles up and ports 3002–3005 free. Nx caches test targets, so bypass the cache to prove live
behavior: `NX_SKIP_NX_CACHE=true ./x check` (~11 min).

## Telemetry (Go)

```bash
cd apps/telemetry && GOTOOLCHAIN=local go run ./cmd/telemetry   # ingest :3005, gRPC :50051
```

`POST /v1/events` ingests events; `GET /api/sessions/:id/bot-score` (api-gateway) reads scores.
Benchmark (Go vs Node ingest) and its caveats: `.claude/rules/roadmap.md`, Results log.

## Standalone labs

Unrelated to seatlock (import none of its libs, tag `scope:lab`, not on the roadmap); each has a single static UI, no build step.

| Lab | Run | UI | What |
|---|---|---|---|
| `queue-lab` | `pnpm nx serve @lab/queue-lab` | :4001 / :4002 | BullMQ workers, Redis Streams, SSE, multi-instance Socket.io; bulk mailer with DLQ and rate limit. Needs Redis |
| `stream-lab` | `pnpm nx serve @lab/stream-lab` | :4201 | ~1k pings/s fleet-GPS pipeline on RabbitMQ (sharded quorum queues, confirms), live map, p99 latency. Needs Compose `queues`. Design: `docs/events-1k-experiment-design.md`; stress results: `docs/stream-lab-test-results.md` |

## stream-lab

`stream-lab` is a standalone fleet-GPS pipeline, unrelated to seatlock (it imports none of its libs and is tagged `scope:lab`), that sustains ~1k pings/s on RabbitMQ with a sharded quorum-queue topology and publisher confirms.
An aggregator keeps per-vehicle latest state with 1 s zone counts and p50/p99 latency, an anomaly role flags speeding and stopped vehicles, and one static UI at http://127.0.0.1:4201/ shows the live map with `rate`/`burst`/`slow` control.

Run it with `pnpm nx serve @lab/stream-lab` (needs the Compose `queues` profile); design is in `docs/events-1k-experiment-design.md` and stress results in `docs/stream-lab-test-results.md`.

## Architecture and decisions

`CLAUDE.md` is the entry point. Details live in `.claude/rules/`:
`architecture.md` · `decisions.md` · `messaging.md` · `event-sourcing.md` · `conventions.md`
· `testing.md` · `infra.md` · `roadmap.md`. Each app has its own `CLAUDE.md`.

Invariants worth knowing: Kafka is the only source of truth (Postgres/Redis are rebuildable);
seat writes go through `seat-writer` only; no raw broker clients outside `libs/messaging`.

## Known gaps

No auth on admin/telemetry endpoints, k6 load proofs not yet run, no checkout UI. Full list:
`CLAUDE.md` § STATE.
