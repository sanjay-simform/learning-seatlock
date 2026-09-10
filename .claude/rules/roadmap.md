# Roadmap

Thin vertical slice first, then one topic per phase. Each phase: written plan → user approval →
build → verify → update `CLAUDE.md` § STATE. **Never start a phase without approval.**

| # | Phase | Delivers | Concepts | Status |
|---|---|---|---|---|
| 1 | Thin slice | Hold a seat, watch it grey out in another browser tab | Nx, protobuf, Kafka command log, naive single-writer, one projection, Socket.io + Redis adapter | **approved, in progress** |
| 2 | Write hardening | Snapshots + recovery | compacted topic, restore-on-assignment, replay, idempotency keys, oversell proof under k6, kill-the-writer | not started |
| 3 | Read side | Multiple projections | checkpoints, rebuild-from-zero, Redis vs Postgres projections, lag measurement | not started |
| 4 | Work queues | Notifications + expiry | RabbitMQ topology, DLX, delayed exchange, retry backoff, notification drivers | not started |
| 5 | Saga | Payments + refunds | hand-rolled event-sourced orchestrator, mock PSP with failures/dupes, compensation, mass refund | not started |
| 6 | Waiting room | Admission control | tokens, live queue position, rate limiting, backpressure, fairness | not started |
| 7 | Telemetry (Go) | Firehose + bot detection | franz-go, windowed aggregation, Postgres rollups, gRPC query API, Go vs Node benchmark | not started |
| 8 | Gate scanning | Offline-tolerant scanners | edge dedup, partition tolerance, reconciliation | not started |
| 9 | Scale + chaos | Proof | k6 profiles, failure injection, benchmark write-ups | not started |

## Phase 1 — approved scope

**In:** Nx workspace (`@seatlock/*`), Compose `infra` profile, protobuf contracts + Buf,
`libs/contracts` + `libs/domain` + `libs/messaging` + `libs/logging`, and:
`api-gateway` (REST: list events, seat map, POST hold) · `seat-writer` (Confluent client, manual
offsets, in-memory state, **replay from 0 on start**) · `projector` (seat map → Redis + Postgres) ·
`realtime-gateway` (Socket.io + Redis adapter) · `web` (Next.js seat map).
Plus: `.claude/` context layer, Nx tags, `./x` CLI, `git init`.

**Deliberately out:** snapshots, hold expiry, payments, auth, waiting room, RabbitMQ, Go service,
gate scanning. Do not add them early — each is a later phase's lesson.

**Verify:** `./x up infra` → serve → two browser tabs → hold `A-12` in one → greys out in the other
within ~100ms. Plus an aggregate spec (given `SeatsHeld`, when `HoldSeats` same seat → rejected)
and `./x trace <id>` showing the full hop chain.

## Results log

Append measured numbers per phase. Empty until Phase 2's k6 runs.
