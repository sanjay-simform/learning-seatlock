# Decisions

Every row was chosen by the user. Do not revisit without asking. `~` = deliberate learning trade-off.

| # | Decision | Chosen | Rejected (why it lost) |
|---|---|---|---|
| 1 | Domain | Reserved-seat ticketing (`seatlock`) | Logistics (no hot-resource contention), incident mgmt, trading |
| 2 | Inventory | Reserved seats, 1 performance/event, price tiers | GA pools, multi-showtime, timed-entry — "no advanced complexity" |
| 3 | Monorepo | Nx | Turborepo (no boundary enforcement), pnpm-only (no affected graph), Nest monorepo mode (no caching) |
| 4 | Runtime | NestJS + 1 Go service | TS-only (no polyglot contract lesson), +Python, all three |
| 5 | Go role | Telemetry ingestion + stream processing | Seat engine (keeps core domain in Nest), WS gateway (competes with Socket.io goal), gate scanner (too low volume) |
| 6 | Services | 6 by bounded context | 10+ (~1.8GB Node, can't run full system on 6GB), 3 (loses distributed lessons) |
| 7 | Event store | Kafka | Postgres event store (the safer real-world answer — user chose Kafka deliberately), KurrentDB (license not OSI), MongoDB (SSPL) |
| 8 | Write concurrency | Command log + single-writer per partition | Redis Lua arbiter, Postgres version table, switching to Postgres event store |
| 9 | Writer state | In-memory + snapshot to compacted topic | Full replay (recovery grows unbounded), RocksDB (native dep), Redis (breaks single-writer point) |
| 10 | Kafka ↔ Rabbit | Kafka = commands/events/telemetry; Rabbit = work queues | Rabbit-for-everything, Kafka-for-everything, duplicate one flow in both |
| 11 | Read models | Postgres (relational + search + analytics) + Redis (hot) | OpenSearch, ClickHouse — RAM budget |
| 12 | Telemetry storage | Raw in Kafka, rollups in Postgres | Partitioned raw tables, TimescaleDB (best features are source-available, not OSI) |
| 13 | Contracts | Protobuf + Buf, no registry | Avro + Apicurio (extra container), JSON Schema + CloudEvents, all three |
| 14 | Frontend | Next.js App Router + Tailwind + shadcn/ui + TanStack Query + Zustand, SVG seat map | Vite SPA, Angular, Pages Router, canvas (revisit if stadium profile lags) |
| 15 | Real-time | Dedicated Socket.io gateway, N replicas, Redis adapter | Embedded in API (can't scale WS independently), + presence service |
| 16 | Sync comms | REST + OpenAPI outward, gRPC inward | Events-only (too strict), GraphQL BFF (overlaps Socket.io goal), Nest RMQ RPC |
| 17 | Sagas | Hand-rolled event-sourced orchestrator | Choreography-only, Temporal (new infra + hides the failure handling we want to build), both |
| 18 | Local runtime | Compose with profiles | kind/k3d (slow loop), Tilt, Compose→k8s later |
| 19 | Debugging | pino NDJSON + jq + `./x` scripts + correlation ids | Grafana/Prom/Tempo (~500MB, unreadable by AI), SigNoz, OTel-to-file, nothing |
| 20 | Observability stack | None | ~ deliberate: async debugging is via `./x trace` only |
| 21 | Auth | Hand-rolled `jose` tokens in Nest | Keycloak (container + its own DB), Zitadel/Ory, phased Keycloak |
| 22 | Testing | Vitest (unit + aggregate + e2e) + k6 | Testcontainers (~ dropped: e2e runs against Compose infra), chaos/Toxiproxy (~ dropped) |
| 23 | Scale | Configurable profiles: theatre/arena/stadium | Fixed 20k arena, 2k theatre, 50k stadium |
| 24 | Kafka client (Node) | Nest transport for consumers + `@confluentinc/kafka-javascript` in seat-writer | KafkaJS (unmaintained since Feb 2023), Platformatic, Nest-transport-everywhere (no rebalance hooks → breaks single-writer) |
| 25 | Kafka client (Go) | franz-go | confluent-kafka-go (cgo), segmentio/kafka-go (weaker consumer groups) |
| 26 | RabbitMQ | Nest RMQ transport + amqplib topology bootstrap | amqplib-only, Nest-transport-only (can't declare DLX/delayed exchange) |
| 27 | Postgres | TypeORM | Drizzle, Kysely, Prisma — user preference; use QueryBuilder `orUpdate` for projection upserts |
| 28 | Test runner | Vitest everywhere | Jest (slow on 6GB), split Jest/Vitest |
| 29 | Notifications | Driver interface: `log` \| `smtp` \| `fcm` | Mailpit (UI not needed). `log` is the default so dev/tests need no creds |
| 30 | Docs | Minimal README + `.claude/rules/` + per-app CLAUDE.md | ADR-per-file (token-expensive to load), labs, full curriculum |
| 31 | AI tooling | CLAUDE.md + Nx boundaries + hook + skills + subagents + ripwire | — |
| 32 | Search protocol | ripwire → rg → (grep blocked by hook) + `./x find` wrapper | Rules-only (drifts in long sessions) |
| 33 | Subagent models | No pinning — inherit current model | Sonnet/Haiku split, Opus for review |
| 34 | Context map | Live `ripwire`, no cached map | Committed map.xml (goes stale, model trusts it anyway) |
| 35 | Git | `git init`, no CI | GitHub Actions, remote + PR workflow |
| 36 | Sequencing | Thin slice first, written plan + user approval per phase | Bottom-up by topic, infra-first |
| 37 | Go telemetry checkpointing & gateway gRPC client (assistant call, Phase 7, unreviewed by user: made after the user said "go ahead") | Postgres-transactional checkpoint (`telemetry_progress` written with the rollups), no Kafka consumer group; api-gateway calls telemetry via grpc-js + the generated descriptor; single telemetry instance | Consumer group + offset commit (not atomic with the rollup write: double count or loss on crash), Kafka transactions (blocked on the Compose broker, see messaging.md), Nest gRPC transport / proto-loader (runtime .proto loading, hand-written types), connectrpc (grpc-js is the standard HTTP/2 client and already an optional peer of `@nestjs/microservices`), multi-instance with fencing (not needed yet) |
| 38 | Phase 8 gate-scanning design (assistant calls, unreviewed by user individually: user said "just draft it with your defaults", then approved the draft as a whole) | Availability-first (every gate accepts offline, duplicates found at reconciliation); Ed25519 credentials derived from `OrderConfirmed.seatIds`, signed on read, no issuance event; reconciliation = commutative fold run as a projection (no host); scan facts on `seatlock.scans.v1` written by api-gateway (documented boundary deviation, like telemetry ingest); one shared `GATE_SYNC_KEY` | Pre-partitioned ticket space per gate (refuses tickets offline), stateful workflow host for reconciliation (single writer not needed for a commutative fold), per-device auth/PKI (out of scope) |

## Known trade-offs accepted

- **Kafka as event store has no atomic compare-and-append.** Concurrency comes from partition
  ownership (single writer), not from `expectedVersion` CAS. Consequence: writes for a partition
  pause during rebalance. This is the deal.
- **No observability stack.** A stalled saga is diagnosed with `./x trace <correlationId>`.
- **Snapshot lag = replay time.** Recovery cost is bounded by snapshot interval, not history size.
