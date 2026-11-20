# Phase 7 — Telemetry (Go) — design

Status: drafted with defaults after "go ahead" (user opted out of questions). All calls below are mine; correct any.

## Intent
First Go service. Learn franz-go, windowed stream aggregation, and a Go-vs-Node throughput comparison. Browser-style event firehose in,
rollups + bot scores out. Kafka stays the source of truth; Postgres rollups are derived and rebuildable.

## Goals
- `apps/telemetry` (Go 1.24, franz-go): HTTP ingest :3005 -> `seatlock.telemetry.v1` (key `sessionId`, 3 partitions, 1h retention).
- Single-instance consumer (no Kafka consumer group; reads all 3 partitions directly, resumes from a Postgres checkpoint): tumbling event-time windows, rollups + bot scores to Postgres (telemetry-owned tables).
- gRPC query API :50051: `GetBotScore(sessionId)`, `GetRollups(performanceId, fromMs, toMs)`.
- api-gateway read-through route calling that gRPC (the one documented sync hop).
- Load generator (human + bot-like sessions) and a Go vs Node ingest benchmark, numbers recorded in roadmap.

## Non-goals / anti-goals
- No acting on bot scores (no blocking holds, no waiting-room integration). Score is read-only data.
- No Prometheus/OTel; logs are NDJSON + `./x`-style scripts. No hosted deps. No ML; rules only.
- Not a full second Node service: Node side is a minimal baseline of the same ingest path.
- Failure mode to avoid: rollups that differ after a rebuild from the log.

## Design
- **Contract**: `proto/seatlock/v1/telemetry.proto` — `TelemetryEvent {sessionId, performanceId, kind, tsMs, userAgent, ipHash}`,
  carried in the existing envelope (eventId/correlationId/causationId). Query service `TelemetryQuery` in the same file. Append-only fields.
  Go code generated with a local `protoc-gen-go` / `protoc-gen-go-grpc` via `buf.gen.yaml` (no remote plugins).
- **Ingest**: `POST /v1/events` batch JSON, validated at the boundary (size cap, field checks), mapped to protobuf, produced with explicit
  partition = `partitionForKey` equivalent (must hash like the TS side; add a Go port with a shared golden-vector test).
- **Windowing**: 10s tumbling windows by event time per partition; watermark = max event time seen − allowed lateness (5s); a window is
  flushed on watermark pass; later events are counted in a `late_dropped` metric, not applied. No consumer group: group offsets cannot be
  committed atomically with the Postgres flush, and a committed-offset restart would re-feed events of already-flushed windows and overwrite
  them with partial values. Instead `telemetry_progress(partition, resume_offset, closed_before_ms)` is written in the same Postgres
  transaction as the rollups + bot scores of a closing window; restart resumes from it, so open windows are rebuilt by replay and closed windows
  are never re-flushed partially. Flush = Postgres upsert keyed by `telemetry_rollups (window_start_ms, performance_id, kind, partition)` /
  `(sessionId, windowStartMs)`, SET not ADD; reads SUM rollups across partitions (exact: a session lives on one partition). Single instance only (no fencing; same class as other writers).
- **Rebuild**: delete the telemetry tables' rows (or use a fresh `TELEMETRY_PG_SCHEMA`) and replay from the log start. Retention is 1h, so a
  from-zero rebuild only reproduces the last hour; older rollups exist only in Postgres (derived, but not re-derivable past retention). Accepted.
- **Bot rules** (pure function over per-session window stats, table-tested): events/s above threshold, hold attempts with no preceding
  seat-map view, inter-event timing variance below human floor. Output `score 0..100` + `reasons[]`. Thresholds are constants, not config.
- **Storage**: SQL migration owned by telemetry, applied at startup (pgx). Tables: `telemetry_rollups`, `telemetry_bot_scores`.
- **Layout**: `apps/telemetry/{cmd/telemetry,cmd/loadgen,internal/{ingest,window,botrules,store,grpcapi}}`, own `go.mod`,
  Nx targets in `apps/telemetry/package.json` wrapping `go build/vet/test` so `./x check` covers it. slog JSON to `logs/telemetry.jsonl`.
- **Node baseline**: single script `tools/scripts/src/bench-node-ingest.ts` using `libs/messaging` + `node:http`, same endpoint/payload; `loadgen` drives both.
  k6 is unavailable, so loadgen is a Go tool.
- **api-gateway**: `GET /sessions/:id/bot-score` -> gRPC client. Admin auth does not exist yet; route documented as unauthenticated (gap).

## Approaches considered
1. Kafka Streams-style windowing hand-rolled in Go over franz-go (chosen): teaches watermarks/late events; small.
2. Flush raw counts and aggregate in SQL at query time: simple, but skips the windowing lesson and bot scoring in-stream.
3. Embed a stream lib (e.g. goka/benthos): hides the lesson, adds a dependency.

## Verification
- Go unit tests: window assign/watermark/late, bot rules table, partition golden vectors.
- Integration (live infra): produce a known stream, assert rollups; drop tables (fresh schema), rebuild, assert identical rows;
  stop the in-process runner mid-stream by ctx cancel (the engine holds no shutdown work, so this equals a crash), restart, assert no
  double count (set-not-add).
- Benchmark: loadgen vs Go and Node ingest, events/s and p95, recorded in roadmap.

## Left to builder
Window/lateness constants tuning, exact event kinds, benchmark payload size.
