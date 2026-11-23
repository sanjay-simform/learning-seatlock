# Infra

Docker Compose with profiles. **~6GB usable RAM — never run everything at once.**

## Profiles

| Profile | Contains | ~RAM |
|---|---|---|
| `infra` | kafka, postgres, redis | 800MB |
| `queues` | rabbitmq | 120MB |
| `apps` | the Nest services | 600MB |
| `full` | everything | 1.6GB+ |

Preferred dev loop: infra in Docker, services natively via Nx (faster reload, less RAM).
`./x up infra` then `pnpm nx run-many -t serve --projects=...`.

## Images and pins

Pin exact versions — never `latest`. Resolved during Phase 1, recorded here:

| Service | Image | Notes |
|---|---|---|
| Kafka | `apache/kafka:4.1.1` (KRaft, single node) | `KAFKA_HEAP_OPTS=-Xmx512m -Xms512m`. No ZooKeeper |
| Postgres | `postgres:17-alpine` | `shared_buffers=128MB` |
| Redis | `redis:8-alpine` | AGPLv3 build, `--appendonly no` in dev |
| RabbitMQ | `seatlock/rabbitmq:4.2.9-delayed`, built from `tools/compose/rabbitmq/Dockerfile` on `rabbitmq:4.2.9-management-alpine` + delayed-message plugin `4.2.0` (sha256-verified) | plugin has no 4.3/4.4 release; base pinned to 4.2.x to match its minor |

## Ports

**Host ports are non-standard** — this machine already runs something on 5432/6379/9092 for
another project, so Compose maps to `19092`/`15432`/`16379` instead. Never assume the default
port; read `.env` / `docker-compose.yml`. Nx-served apps (native, not containerized) connect to
these host ports; only container-to-container traffic inside Compose uses the standard internal
port (e.g. `kafka:9092`).

| Port | Service | | Port | Service |
|---|---|---|---|---|
| 3000 | api-gateway | | 3004 | seat-writer (health) |
| 3001 | realtime-gateway | | 3005 | telemetry HTTP |
| 3002 | projector (health) | | 50051 | telemetry gRPC |
| 3003 | workflow (health) | | 4200 | web (Next.js) |
| **19092** | kafka (host) | | **15432** | postgres (host) |
| **16379** | redis (host) | | 5672 / 15672 | rabbitmq / mgmt |

## Env

`.env.example` is the contract — every variable used must appear there with a safe default.
`.env` is gitignored. Secrets never enter the repo.

Key vars: `KAFKA_BROKERS`, `POSTGRES_URL`, `REDIS_URL`, `RABBITMQ_URL`, `JWT_PRIVATE_KEY`,
`NOTIFICATION_DRIVER` (default `log`), `HOLD_TTL_SECONDS` (default 300, max 86400),
`PAYMENT_TIMEOUT_MS` (workflow saga: ms a PSP charge attempt may go unanswered; default 10000, 100..600000),
`SEAT_PROFILE`, `LOG_DIR`.

Waiting room (Phase 6): `WAITING_ROOM_ENABLED` (api-gateway; `true`|`false`, default `false`, anything else aborts startup; when `true`,
`POST /holds` needs a valid `X-Admission-Token`). `ADMISSION_SECRET` (api-gateway HMAC key; required and >= 32 chars only when enabled; leave empty
otherwise, never committed, never logged). Workflow host: `ADMISSION_TICK_MS` (1000, 50..60000), `ADMISSION_BATCH` (10, 1..1000: max admits per tick),
`ADMISSION_CAPACITY` (100, 1..100000: max concurrently ADMITTED per performance), `ADMISSION_TTL_MS` (120000, 1000..3600000: admission lifetime).

Gate scanning (Phase 8, api-gateway): `GATES_ENABLED` (`true`|`false`, default `false`, anything else aborts startup; disabled = the 4 gate/ticket routes 404, controllers not registered).
When `true`: `GATE_SYNC_KEY` (>= 32 chars; scanners send it as `X-Gate-Key`) and `TICKET_SIGNING_KEY` (Ed25519 PKCS8 private key PEM, or base64 of the PEM; public key is derived
for `GET /gates/public-key`) are required; never committed, never logged. `seatlock.scans.v1` is created by `ensureTopics` (called at api-gateway, realtime-gateway, projector and workflow startup). Test-only overrides (not in `.env.example`): `API_GATEWAY_SCANS_TOPIC` (api-gateway), `PROJECTOR_SCANS_TOPIC` and `PROJECTOR_GATE_GROUP_PURPOSE` (projector; defaults `seatlock.scans.v1` / `gate-redis`).
`.env.example` carries `GATES_ENABLED=false` and empty `GATE_SYNC_KEY` / `TICKET_SIGNING_KEY`; the keys have no safe default, so enabling gates requires supplying them.

Telemetry (Phase 7, `apps/telemetry`): `TELEMETRY_HTTP_PORT` (3005), `TELEMETRY_GRPC_PORT` (50051), `TELEMETRY_TOPIC` (`seatlock.telemetry.v1`), `TELEMETRY_PG_SCHEMA`
(`public`; tests/benchmarks use run-scoped schemas), plus `KAFKA_BROKERS`/`POSTGRES_URL`. api-gateway: `TELEMETRY_GRPC_URL` (default `127.0.0.1:50051`; `localhost` dial timed out on the dev machine).
Telemetry runs natively, not in Compose: `pnpm nx run @seatlock/telemetry:serve` (= `go run ./cmd/telemetry`). Toolchain Go 1.24.5, `GOTOOLCHAIN=local`.
Ingest + gRPC are unauthenticated and bound to all interfaces.

`NOTIFICATION_DRIVER`: only `log` is implemented — `workflow` aborts startup on anything else.
`smtp`/`fcm` are future; their credentials will be user-supplied and only read when selected.
Tests and normal dev run on `log` and need no credentials.

## Logs

`logs/<service>.jsonl`, gitignored, rotated by `./x logs --truncate`. This directory is the
debugging surface — `./x trace`, `./x lag` and `./x dlq` all read from it plus the broker CLIs.
