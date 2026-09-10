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
| Kafka | `apache/kafka` (KRaft, single node) | `KAFKA_HEAP_OPTS=-Xmx512m -Xms512m`. No ZooKeeper |
| Postgres | `postgres` (alpine) | `shared_buffers=128MB` |
| Redis | `redis` (alpine) | AGPL build, `--appendonly no` in dev |
| RabbitMQ | `rabbitmq` (management-alpine + delayed-message plugin) | plugin needed for delayed exchange |

## Ports

| 3000 | api-gateway | 3004 | seat-writer (health) |
| 3001 | realtime-gateway | 3005 | telemetry HTTP |
| 3002 | projector (health) | 50051 | telemetry gRPC |
| 3003 | workflow (health) | 4200 | web (Next.js) |
| 9092 | kafka | 5432 | postgres |
| 6379 | redis | 5672 / 15672 | rabbitmq / mgmt |

## Env

`.env.example` is the contract — every variable used must appear there with a safe default.
`.env` is gitignored. Secrets never enter the repo.

Key vars: `KAFKA_BROKERS`, `POSTGRES_URL`, `REDIS_URL`, `RABBITMQ_URL`, `JWT_PRIVATE_KEY`,
`NOTIFICATION_DRIVER` (`log`|`smtp`|`fcm`, default `log`), `SEAT_PROFILE`, `LOG_DIR`.

SMTP and FCM credentials are user-supplied and only read when the driver is selected. Tests and
normal dev run on `log` and need no credentials.

## Logs

`logs/<service>.jsonl`, gitignored, rotated by `./x logs --truncate`. This directory is the
debugging surface — `./x trace`, `./x lag` and `./x dlq` all read from it plus the broker CLIs.
