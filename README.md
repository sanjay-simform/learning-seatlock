# seatlock

Event-driven ticketing platform — a learning project for real-time and event-driven architecture.
Kafka as event store with single-writer-per-partition concurrency, CQRS read models, hand-rolled
sagas, Socket.io fan-out, Redis, RabbitMQ work queues, and a Go telemetry pipeline.
Nx monorepo: NestJS services + Next.js frontend.

Everything self-hosted and open source. Runs on Docker Compose, ~6GB RAM.

## Quick start

```bash
./x help          # dev CLI
./x map           # architecture map
```

Phase 1 (workspace scaffolding) is in progress — see `.claude/rules/roadmap.md`.

## Architecture and decisions

`CLAUDE.md` is the entry point. Details live in `.claude/rules/`:
`architecture.md` · `decisions.md` · `messaging.md` · `event-sourcing.md` · `conventions.md`
· `testing.md` · `infra.md` · `roadmap.md`
