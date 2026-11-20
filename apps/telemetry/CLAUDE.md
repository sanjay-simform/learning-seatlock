# telemetry (Go)

Firehose ingest -> Kafka -> event-time windowed rollups + bot scores in Postgres -> gRPC query. First Go code in the repo.
Spec/plan: `docs/superpowers/{specs,plans}/2026-11-20-phase7-telemetry*.md`.

## Contract
- Topic `seatlock.telemetry.v1` (key `sessionId`, 3 partitions, 1h retention). Envelope `seatlock.v1.Envelope`, type `seatlock.v1.TelemetryEvent`.
- Ports: HTTP 3005, gRPC 50051 (`TelemetryQuery`: `GetBotScore`, `GetRollups`). Env: `TELEMETRY_*` in `.env.example`, plus `KAFKA_BROKERS`, `POSTGRES_URL`.
- Own `go.mod` (`github.com/seatlock/telemetry`, go 1.24). franz-go only here; never in `libs/messaging`.

## Design
- NO Kafka consumer group. `telemetry_progress(partition, resume_offset, closed_before_ms)` is written in the same Postgres tx as a
  closing window's rollups + scores; restart resumes from it. Rebuild = clear tables / fresh `TELEMETRY_PG_SCHEMA`, replay from log start
  (1h retention: only the last hour is re-derivable). Single instance, no fencing.
- Windows 10s tumbling by event time, lateness 5s, watermark per partition. SET-not-ADD upserts.
- `rollup.Run` (one goroutine): direct `ConsumePartitions` from `telemetry_progress` (none -> log start) on its own client built from
  `cl.Opts()` + `NoResetOffset` (out-of-range = error). Checkpoint below log-start / above end -> error, never a fallback.
  Idle flush after 25s (2x window + lateness). Logs via `slog.Default()` (main sets it).
- `telemetry_rollups` is keyed per source partition; `Store.Rollups` SUMs over partitions (exact: a session lives on one partition).

## Codegen
- `proto/buf.gen.go.yaml` -> `apps/telemetry/internal/gen` (committed). Plugins (go install): `protoc-gen-go` v1.36.6,
  `protoc-gen-go-grpc` v1.5.1. Run from `proto/` with `node_modules/.bin` and `~/go/bin` on PATH: `buf generate --template buf.gen.go.yaml`.
- Existing `.proto` files have no `go_package`; managed mode sets it. Don't add one.

## Gotchas
- Toolchain here is Go 1.24.5; newer dep releases (pgx >= 5.13, kadm >= 1.20) require 1.25/1.26 and `GOTOOLCHAIN=auto` silently
  upgrades go.mod. Deps pinned (franz-go 1.19.5, kadm 1.16.0, pgx 5.7.5, grpc 1.73.0); use `GOTOOLCHAIN=local` when running `go get`.
- `tools.go` (build tag `tools`) keeps not-yet-imported deps in go.mod; delete it once real code imports them.
- Nx targets: lint = gofmt + vet, typecheck = go build, test = go test (`parallelism:false`). Tests need KAFKA_BROKERS +
  POSTGRES_URL exported (no `.env` is loaded); live suite `test/rollup_integration_test.go` uses run-scoped topics/schemas.
