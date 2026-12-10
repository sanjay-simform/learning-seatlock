# seatlock

A **learning project** that sells reserved seats for events: a live seat map, a real-time hold
timer, an event-driven checkout saga and a waiting room.

> Event-driven reserved-seat ticketing platform — a **learning project** for real-time and
> event-driven architecture. Kafka is the event store (single writer per partition), with CQRS read
> models, hand-rolled sagas, a waiting room, Socket.io fan-out, RabbitMQ work queues, and a Go
> telemetry pipeline. Nx monorepo: NestJS services, one Go service, Next.js frontend.
> Everything is self-hosted and open source; it runs on ~6GB RAM.

## Status

Phases 1–9 of 9 built. Details: `.claude/rules/roadmap.md`.

## App workflow

1. **Browse** `/` — event cards listing performances, refreshed every 5s; the
   `local-`/`smoke-`/`perf-` e2e fixtures stay hidden behind a toggle.
2. **Open a performance** — `/performances/[id]` shows the live seat map over Socket.io
   (a snapshot, then deltas), with seats available, held, sold or cancelled.
3. **Join the waiting room only if you need to** — the panel appears when a hold answers
   `401` (`WAITING_ROOM_ENABLED=true`) or from the "Busy? Use the waiting room" link; you
   watch your position, the host's admit tick passes you, and the pass holds a slot.
4. **Pick up to 6 seats and Reserve** — the hold request returns `202`, so the page treats the
   seats turning held as success and gives up after 8s; the countdown is client-side, and
   "Choose different seats" never releases a hold (seats free at TTL).
5. **Pay with a test card** — the mock PSP tokens cover approve, decline, flaky, slow,
   timeout, lost, duplicate and refund-fail; paying takes you to `/orders/[orderId]`.
6. **Follow the order** — `/orders/[orderId]` polls `GET /orders/:id` every 1.5s until a
   final status and maps it to a three-step tracker: payment → seats confirmed → booked,
   or a refund/failure outcome.
7. **Operator view** — `/ops` looks up a session's bot score and cancels a performance
   (mass refund); it is unauthenticated, like the API routes.
8. Gate scanning exists in the backend (ticket credentials, gate sync) but has **no web UI** yet.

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

## Architecture and decisions

`CLAUDE.md` is the entry point. Details live in `.claude/rules/`:
`architecture.md` · `decisions.md` · `messaging.md` · `event-sourcing.md` · `conventions.md`
· `testing.md` · `infra.md` · `roadmap.md`. Each app has its own `CLAUDE.md`.

Invariants worth knowing: Kafka is the only source of truth (Postgres/Redis are rebuildable);
seat writes go through `seat-writer` only; no raw broker clients outside `libs/messaging`.

## Known gaps

No auth on admin/telemetry endpoints, k6 load proofs not yet run, no price catalogue (the
client-chosen `amountCents` is never checked), the waiting-room gate-on `401` path unverified in a
browser. Full list: `CLAUDE.md` § STATE.
