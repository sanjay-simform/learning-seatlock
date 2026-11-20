# Phase 7 — Telemetry (Go) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers-extended-cc:subagent-driven-development (recommended) or superpowers-extended-cc:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Go telemetry service: HTTP firehose ingest -> Kafka -> event-time windowed rollups + bot scores in Postgres -> gRPC query, plus a Go-vs-Node ingest benchmark.

**Architecture:** `apps/telemetry` (own `go.mod`, franz-go, pgx, grpc). Ingest produces protobuf envelopes to `seatlock.telemetry.v1`. A single-instance consumer reads all 3 partitions directly (no group), folds events into per-partition tumbling windows, and on window close writes rollups + bot scores + a progress checkpoint in ONE Postgres transaction (SET-not-ADD). Restart resumes from the checkpoint, so open windows are rebuilt by replay and closed windows are never re-flushed partially.

**Tech Stack:** Go 1.24.5, `github.com/twmb/franz-go`, `github.com/jackc/pgx/v5`, `google.golang.org/grpc`, `google.golang.org/protobuf`, `github.com/google/uuid` (v7), buf (local plugins `protoc-gen-go`, `protoc-gen-go-grpc` via `go install`), Nx `nx:run-commands` wrappers.

**Spec:** `docs/superpowers/specs/2026-11-20-phase7-telemetry-design.md`

## Spec amendments (decided while planning; edit the spec in Task 0)
- **No Kafka consumer group.** Group offsets cannot be committed atomically with the Postgres flush, and a committed-offset restart would re-feed events of already-flushed windows and overwrite them with partial values. Instead `telemetry_progress(partition, resume_offset, closed_before_ms)` is written in the flush transaction. "Rebuild" = delete the telemetry tables' rows (or use a fresh `TELEMETRY_PG_SCHEMA`) and replay from the log start. Single instance only (no fencing; same class as other writers).
- Retention is 1h, so a from-zero rebuild only reproduces the last hour; older rollups exist only in Postgres. Accept and document (rollups are derived but older than retention are not re-derivable).

## Global Constraints
- Kafka is source of truth; Postgres rollups derived. Only telemetry writes its tables. No raw Kafka client outside `libs/messaging` applies to TS; Go uses franz-go inside `apps/telemetry` only.
- Topic `seatlock.telemetry.v1`: key `sessionId`, 3 partitions, retention 1h (`retention.ms=3600000`). Partition = FNV-1a 32-bit over UTF-16 code units of the key, `% 3` — identical to `libs/messaging/src/lib/partition-key.ts` `partitionForKey`. Every produce passes an explicit partition (`kgo.ManualPartitioner`).
- Envelope = `seatlock.v1.Envelope` (`event_id` uuidv7, `correlation_id`, `causation_id`, `occurred_at_ms`, `type`, `payload`); type string `seatlock.v1.TelemetryEvent`. Mirror ids into Kafka headers `eventId`/`correlationId`/`causationId`.
- Windows: 10_000 ms tumbling by event time `ts_ms`; allowed lateness 5_000 ms; watermark per partition = max `ts_ms` seen - 5_000; window `[s, s+10000)` closes when `s+10000 <= watermark`. Event whose window already closed (`s+10000 <= watermark` at arrival, or `<= closed_before_ms`) is counted into `late_dropped` metric (log only, not stored) and NOT applied.
- Proto fields append-only; `buf lint` + `buf breaking` must stay clean. Go generation uses a separate `proto/buf.gen.go.yaml` with managed mode `go_package_prefix` — do NOT add `go_package` to existing `.proto` files.
- Ports: HTTP 3005, gRPC 50051. Env (add to `.env.example` with safe defaults): `TELEMETRY_HTTP_PORT=3005`, `TELEMETRY_GRPC_PORT=50051`, `TELEMETRY_TOPIC=seatlock.telemetry.v1`, `TELEMETRY_PG_SCHEMA=public`, reuse `KAFKA_BROKERS` (host 19092) and `POSTGRES_URL` (host 15432).
- Logs: slog JSON to stdout and `logs/telemetry.jsonl` with `time,level,service,msg,correlationId,causationId`. Never log `ipHash` raw values beyond the first 8 chars, never log payload bodies.
- Conventions: Go `cmd/`+`internal/`, errors wrapped `%w`, `context` on every blocking call, no global state, `gofmt`/`go vet` clean. Constants (thresholds) not config.
- Nothing hosted/SaaS; no observability stack.

**User decisions (already made):** "go ahead" — user opted out of questions; all design calls are the assistant's (see spec).

## Review Focus
- Malformed ingest bodies (oversized batch, empty `sessionId`, non-ASCII/very long `sessionId`, `tsMs` far in the future/past) -> 400, nothing produced; a future `tsMs` must not drag the watermark and force-close every window (clamp/reject beyond now+60s).
- Out-of-order and duplicate Kafka events (same `eventId` twice) -> window counts stay set-correct; duplicates counted once (dedupe by `eventId` within an open window).
- Crash between flush and next poll / mid-window: restart yields identical rows to an uninterrupted run, no partial overwrite of a closed window.
- Idle partitions never advance the watermark, so the last windows stay open indefinitely; a periodic idle flush (wall-clock based) must close windows after 2x window + lateness of no traffic, without breaking determinism of event-time results.
- Resume offset older than the partition's log-start offset (retention) -> fail loudly, never silently skip (project rule).

---

### Task 0: Go toolchain, proto contract, Nx project skeleton

**Goal:** A buildable empty Go module wired into Nx and `./x check`, with the telemetry proto and generated Go code.

**Files:**
- Create: `proto/seatlock/v1/telemetry.proto`, `proto/buf.gen.go.yaml`
- Create: `apps/telemetry/go.mod`, `apps/telemetry/package.json`, `apps/telemetry/CLAUDE.md`, `apps/telemetry/cmd/telemetry/main.go` (stub), `apps/telemetry/internal/gen/` (generated, committed)
- Modify: `.env.example`, `docs/superpowers/specs/2026-11-20-phase7-telemetry-design.md` (apply the amendments above)

**Acceptance Criteria:**
- [ ] `telemetry.proto` defines `enum EventKind {EVENT_KIND_UNSPECIFIED=0; VIEW_SEATMAP=1; HOLD_ATTEMPT=2; QUEUE_JOIN=3; PAGE_VIEW=4;}`, `message TelemetryEvent {string session_id=1; string performance_id=2; EventKind kind=3; int64 ts_ms=4; string user_agent=5; string ip_hash=6;}`, and `service TelemetryQuery { rpc GetBotScore(GetBotScoreRequest{string session_id=1}) returns (GetBotScoreResponse{bool found=1; int32 score=2; repeated string reasons=3; int64 window_start_ms=4;}); rpc GetRollups(GetRollupsRequest{string performance_id=1; int64 from_ms=2; int64 to_ms=3}) returns (GetRollupsResponse{repeated Rollup rollups=1}); }` with `Rollup{int64 window_start_ms=1; EventKind kind=2; int64 count=3; int64 distinct_sessions=4;}`.
- [ ] `buf lint` and `buf breaking` (vs master, `,subdir=proto`) clean; generated TS in `libs/contracts/src/gen` includes telemetry; Go generated into `apps/telemetry/internal/gen/seatlock/v1`.
- [ ] `pnpm nx run @seatlock/telemetry:lint|typecheck|test` exist and pass (lint = `gofmt -l` empty + `go vet ./...`; typecheck = `go build ./...`; test = `go test ./...`, `parallelism:false`), tags `type:app`; `./x check` picks the project up.

**Verify:** `pnpm nx run-many -t lint typecheck test -p @seatlock/telemetry` → all pass; `cd proto && node ../node_modules/.bin/buf lint`.

**Steps:**
- [ ] **Step 1:** `go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.x google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest` (pin the versions actually installed in `apps/telemetry/CLAUDE.md`); write `telemetry.proto` as above; run `buf generate` for the existing TS config and `buf generate --template buf.gen.go.yaml` for Go (managed `go_package_prefix: github.com/seatlock/telemetry/internal/gen`, out `../apps/telemetry/internal/gen`, local plugins `protoc-gen-go`, `protoc-gen-go-grpc`).
- [ ] **Step 2:** `go mod init github.com/seatlock/telemetry` in `apps/telemetry`; `go get` franz-go (`github.com/twmb/franz-go/pkg/kgo`, `kadm`), pgx/v5, grpc, google/uuid; stub `main.go` that exits 0.
- [ ] **Step 3:** `package.json` (`name: @seatlock/telemetry`, `nx.targets` with `nx:run-commands` for `build`/`serve`(`go run ./cmd/telemetry`, continuous)/`lint`/`typecheck`/`test`, `nx.tags: ["type:app"]`); confirm `pnpm nx show project @seatlock/telemetry` lists them.
- [ ] **Step 4:** Add env vars to `.env.example`; write `CLAUDE.md` (<30 lines: responsibility, topic, ports, no-group/checkpoint design, gotchas); apply spec amendments.
- [ ] **Step 5:** Run Verify; commit `feat(telemetry): go module, proto contract, nx wiring`.

### Task 1: Kafka partitioner port with shared golden vectors

**Goal:** Go `PartitionForKey` that matches the TS function byte-for-byte.

**Files:**
- Create: `apps/telemetry/internal/partition/partition.go`, `partition_test.go`, `libs/messaging/src/lib/partition-key.golden.json`
- Modify: `libs/messaging/src/lib/partition-key.spec.ts` (assert the same golden file)

**Acceptance Criteria:**
- [ ] `func PartitionForKey(key string, partitions int32) int32` = FNV-1a 32-bit over UTF-16 code units (`unicode/utf16.Encode([]rune(key))`, hash `^= unit` then `*= 0x01000193`), `% partitions`.
- [ ] Golden JSON has >= 12 `{key, partitions, partition}` vectors generated BY THE TS function, including empty string, `"s-1"`, 36-char uuid, `"é"`, `"日本語"`, and an emoji (surrogate pair); both the Go test and the TS spec read it and pass.

**Verify:** `pnpm nx test @seatlock/messaging --skip-nx-cache -t partition` and `pnpm nx run @seatlock/telemetry:test` → pass.

**Steps:**
- [ ] **Step 1:** Generate the golden file with a throwaway node one-liner calling `partitionForKey`; add the assertion to the TS spec (should pass immediately).
- [ ] **Step 2:** Write failing Go test `TestPartitionForKeyMatchesTS` reading the JSON; run → FAIL (undefined).
- [ ] **Step 3:** Implement; run → PASS. Commit `feat(telemetry): partitioner parity with TS`.

### Task 2: Pure window engine

**Goal:** Deterministic per-partition windowing with watermark, lateness, dedupe and resume offset, no I/O.

**Files:**
- Create: `apps/telemetry/internal/window/window.go`, `window_test.go`

**Interfaces:**
```go
type Event struct { Offset int64; EventID, SessionID, PerformanceID string; Kind gen.EventKind; TsMs int64 }
type Closed struct { StartMs int64; Rollups []RollupRow; Sessions []SessionStats }
type RollupRow struct { PerformanceID string; Kind gen.EventKind; Count, DistinctSessions int64 }
type SessionStats struct { SessionID string; Total int64; Holds int64; Views int64; FirstTs, LastTs int64; InterEventVarianceMs2 float64 }
type Engine struct{ /* per-partition */ }
func New(closedBeforeMs int64) *Engine
func (e *Engine) Add(ev Event) (late bool)            // false and applied, or true and dropped
func (e *Engine) Advance(nowWallMs int64, idleAfterMs int64) // idle flush hook
func (e *Engine) Drain() []Closed                       // windows now closed, ascending start; removes them
func (e *Engine) ResumeOffset(nextOffset int64) int64   // min first-offset of open windows, else nextOffset
func (e *Engine) ClosedBeforeMs() int64
```

**Acceptance Criteria:**
- [ ] `TestAssignsWindowByEventTime` (ts 10_001 and 19_999 -> window 10_000; 20_000 -> 20_000).
- [ ] `TestWindowClosesOnWatermark`: events ts 1_000, then ts 16_000 -> watermark 11_000 -> `Drain()` returns window 0 only; window 10_000 stays open.
- [ ] `TestLateEventDropped`: after window 0 closed, event ts 2_000 -> `Add` returns true, not in any later `Drain`.
- [ ] `TestDuplicateEventIDCountedOnce`.
- [ ] `TestEventsBelowClosedBeforeAreSkipped` (engine created with `closedBeforeMs=10_000`, ts 5_000 -> late).
- [ ] `TestResumeOffsetIsOldestOpenWindowFirstOffset` and equals `nextOffset` when nothing is open.
- [ ] `TestFutureTsClamped`: caller-provided `ts_ms` beyond `nowWall+60_000` never advances watermark (engine ignores such ts for watermark and drops the event as invalid — expose as `late=true`; ingest also rejects, this is defence in depth). Needs `Add` to take a wall clock via `Event.ArrivalWallMs`? No: pass `nowWallMs` into `Add(ev, nowWallMs)` — adjust signature accordingly.
- [ ] `TestIdleFlushClosesStaleWindows`: after no events for `idleAfterMs` of wall time, `Advance` raises the watermark to close open windows whose end + lateness is behind wall-clock-derived event time; results identical to what a later in-order event would have produced.
- [ ] `TestReplayDeterminism`: feeding the same event slice twice into fresh engines yields identical `Drain` output (ordered, sessions sorted by id).

**Verify:** `cd apps/telemetry && go test ./internal/window/ -race -count=1` → PASS

**Steps:**
- [ ] **Step 1:** Write all tests above (table style, spec constants 10_000/5_000/60_000); run → FAIL.
- [ ] **Step 2:** Implement `Engine`; `InterEventVarianceMs2` via Welford over sorted-by-arrival gaps within the window (same order in replay => deterministic). `DistinctSessions` per `(performance, kind)`.
- [ ] **Step 3:** Run with `-race`; commit `feat(telemetry): pure window engine`.

### Task 3: Bot rules

**Goal:** Pure, table-tested scoring of per-window session stats.

**Files:**
- Create: `apps/telemetry/internal/botrules/botrules.go`, `botrules_test.go`

**Interfaces:** `func Score(s window.SessionStats, windowMs int64) (score int32, reasons []string)`

**Acceptance Criteria (constants, not config):**
- [ ] Rate: `Total/ (windowMs/1000) > 20` events/s -> +50, reason `HIGH_RATE`.
- [ ] No-view holds: `Holds > 0 && Views == 0` -> +30, reason `HOLD_WITHOUT_VIEW`.
- [ ] Robotic timing: `Total >= 5 && InterEventVarianceMs2 < 25` -> +30, reason `UNIFORM_TIMING`.
- [ ] Score capped at 100; reasons sorted; a normal human session (6 events over 10s, 3 views, 1 hold, variance 400000) -> score 0, nil reasons; a hammering bot (300 events, 0 views, 300 holds, variance 1) -> 100 with all three reasons. Boundary tests at exactly the thresholds.

**Verify:** `cd apps/telemetry && go test ./internal/botrules/ -count=1` → PASS

**Steps:**
- [ ] Failing table test -> implement -> pass -> commit `feat(telemetry): bot rules`.

### Task 4: Postgres store (migration, atomic flush, queries)

**Goal:** Idempotent flush transaction and the read queries.

**Files:**
- Create: `apps/telemetry/internal/store/store.go`, `migrations/001_init.sql` (embedded via `embed`), `store_integration_test.go`

**Interfaces:**
```go
func Open(ctx context.Context, url, schema string) (*Store, error)   // creates schema, applies migrations idempotently
func (s *Store) Progress(ctx context.Context, partition int32) (resumeOffset int64, closedBeforeMs int64, found bool, err error)
func (s *Store) Flush(ctx context.Context, partition int32, closed []window.Closed, resumeOffset, closedBeforeMs int64) error // ONE tx
func (s *Store) BotScore(ctx context.Context, sessionID string) (score int32, reasons []string, windowStartMs int64, found bool, err error) // latest window
func (s *Store) Rollups(ctx context.Context, performanceID string, fromMs, toMs int64) ([]RollupRow, error)
func (s *Store) Close()
```
Tables: `telemetry_rollups(window_start_ms, performance_id, kind, count, distinct_sessions, PRIMARY KEY(window_start_ms, performance_id, kind))`, `telemetry_bot_scores(session_id, window_start_ms, score, reasons text[], PRIMARY KEY(session_id, window_start_ms))`, `telemetry_progress(partition PRIMARY KEY, resume_offset, closed_before_ms)`. Upserts `ON CONFLICT DO UPDATE SET` (never `+`). Only sessions with score > 0 stored in bot_scores except the latest per session is still queryable: store all sessions (score may be 0) so `found` means "seen".

**Acceptance Criteria:**
- [ ] `TestFlushIsIdempotent` (same `Flush` twice -> identical rows, counts not doubled); `TestFlushIsAtomic` (force failure on the progress upsert, e.g. via a canceled ctx after rollups -> no rollup rows remain); `TestBotScoreReturnsLatestWindow`; `TestRollupsRangeFilter`. Tests use a unique `TELEMETRY_PG_SCHEMA` per run (`t_<runid>`) and drop it in cleanup.

**Verify:** `cd apps/telemetry && POSTGRES_URL=... go test ./internal/store/ -count=1` (needs `./x up infra`) → PASS

**Steps:** failing integration tests -> implement with pgx `pgxpool`, `pgx.Tx` batch -> pass -> commit `feat(telemetry): postgres store`.

### Task 5: HTTP ingest + producer

**Goal:** `POST /v1/events` validates, wraps in envelopes, produces.

**Files:**
- Create: `apps/telemetry/internal/ingest/{handler.go,producer.go,handler_test.go}`, `internal/logx/logx.go` (slog setup shared)

**Interfaces:** `type Producer interface{ Produce(ctx, partition int32, key string, env *gen.Envelope) error }` is NOT introduced beyond a func type `type ProduceFn func(ctx context.Context, partition int32, key string, headers map[string]string, value []byte) error` so the handler is unit-testable without Kafka. `func NewHandler(produce ProduceFn, topicPartitions int32, now func() time.Time) http.Handler`.

**Acceptance Criteria:**
- [ ] Body `{"events":[{"sessionId","performanceId","kind":"VIEW_SEATMAP|HOLD_ATTEMPT|QUEUE_JOIN|PAGE_VIEW","tsMs","userAgent"}]}`; client IP from `X-Forwarded-For` first hop else `RemoteAddr`, stored as `ip_hash` = hex SHA-256 truncated to 16 chars of ip (never the raw ip).
- [ ] 400 (nothing produced) for: >500 events, body >256 KiB (`http.MaxBytesReader`), empty/over-64-char/non-`[A-Za-z0-9_-]` `sessionId` (also covers non-ASCII), unknown `kind`, `tsMs` <= 0 or > now+60s or < now-1h. 202 with `{"accepted":n}` on success; produce failure -> 503, no partial-success ambiguity (all-or-nothing is not required, report accepted count only on 202).
- [ ] Each event is its own Kafka record: key `sessionId`, partition `PartitionForKey(sessionId, 3)`, headers `eventId/correlationId/causationId`, envelope `type="seatlock.v1.TelemetryEvent"`, `occurred_at_ms=tsMs`, `event_id` uuidv7, `correlation_id` = request id (`X-Correlation-Id` header or fresh uuid), `causation_id` = `event_id`. Handler unit tests assert on captured `ProduceFn` calls for each rule above.
- [ ] `GET /health` -> 200.

**Verify:** `cd apps/telemetry && go test ./internal/ingest/ -count=1 -race` → PASS

**Steps:** failing handler tests (validation table + produce capture) -> implement handler -> franz-go `ProduceFn` in `producer.go` (`kgo.ManualPartitioner`, `RequiredAcks(AllISRAcks)`, `kadm` ensure topic with 3 partitions and `retention.ms=3600000` at startup, create-only like `ensureTopics`) -> pass -> commit.

### Task 6: Rollup consumer + live integration (kill / rebuild)

**Goal:** Consume all partitions from the checkpoint, run engines, flush atomically; prove restart and rebuild equivalence.

**Files:**
- Create: `apps/telemetry/internal/rollup/runner.go`, `apps/telemetry/test/rollup_integration_test.go`
- Modify: `apps/telemetry/cmd/telemetry/main.go` (wire ingest, runner, graceful SIGTERM/SIGINT)

**Interfaces:** `func Run(ctx context.Context, cl *kgo.Client, st *store.Store, topic string, partitions int32, idleAfter time.Duration) error` — on start per partition: `Progress`; if `found` and `resume_offset` < partition log-start offset (via `kadm.ListStartOffsets`) return an error `resume offset X < log-start offset Y` (never fall back); consume partitions directly with `kgo.ConsumePartitions` at the resume offset (or start); decode envelope + `TelemetryEvent` (unknown envelope type -> skip with warn; known type that fails to unmarshal -> return error, fatal); `Engine.Add`; after each poll batch `Drain`, and if any closed or idle-advance closed: `Flush(partition, closed, engine.ResumeOffset(next), engine.ClosedBeforeMs())`.

**Acceptance Criteria (integration, run-scoped topic `seatlock.telemetry.test.<runid>` + schema `t_<runid>`, in-process runner + producer, no spawned binary needed):**
- [ ] `TestRollupsMatchKnownStream`: 3 sessions (one bot-like), fixed timestamps across 4 windows -> exact expected `telemetry_rollups` rows and bot score > 80 for the bot, 0 for humans, polled with a timeout (no sleeps).
- [ ] `TestRestartMidStreamNoDoubleCountNoPartialOverwrite`: cancel the runner after window 0 flushed but window 1 open, restart, finish stream -> rows identical to an uninterrupted run.
- [ ] `TestRebuildFromLogIsIdentical`: snapshot rows, drop the schema's tables (fresh schema), re-run from zero -> identical rows.
- [ ] `TestResumeBelowLogStartFailsLoudly`: set progress to offset below a truncated start offset (use `DeleteRecords` via kadm) -> `Run` returns the error.
- [ ] `TestDuplicateRecordCountedOnce` (same envelope `event_id` produced twice).
- [ ] `TestIdleFlush`: single burst then silence -> last window appears in rollups within the idle timeout.

**Verify:** `cd apps/telemetry && go test ./test/ -count=1 -race` (infra up) → PASS; then `NX_SKIP_NX_CACHE=true pnpm nx test @seatlock/telemetry` → PASS

**Steps:** failing integration tests -> implement `Run` -> pass -> commit `feat(telemetry): windowed rollup consumer`.

### Task 7: gRPC query API + serve

**Goal:** Serve `TelemetryQuery` on :50051 backed by the store.

**Files:**
- Create: `apps/telemetry/internal/grpcapi/server.go`, `server_test.go`
- Modify: `cmd/telemetry/main.go`

**Acceptance Criteria:**
- [ ] `GetBotScore` unknown session -> `found=false` (not an error); known -> latest window's score + reasons. `GetRollups`: `to_ms <= from_ms` or range > 24h -> `InvalidArgument`; empty `performance_id` -> `InvalidArgument`.
- [ ] Test with an in-process `bufconn` gRPC server over a store stub (small interface local to `grpcapi` is acceptable ONLY if it is the sole consumer-side seam; otherwise use the real store in the integration schema).
- [ ] `go run ./cmd/telemetry` starts HTTP+gRPC+runner, `/health` 200, exits 0 on SIGTERM.

**Verify:** `go test ./internal/grpcapi/ -count=1`; manual: `./x`-style `grpcurl`-free check via `go run ./cmd/telemetry` + `grpcui` is optional; record the `curl` ingest -> rollups row check in the task report.

**Steps:** failing tests -> implement -> pass -> start the binary against live infra, POST 20 events, query via a throwaway Go snippet or `grpcui` -> commit.

### Task 8: Load generator + Node baseline + benchmark

**Goal:** Reproducible Go-vs-Node ingest numbers.

**Files:**
- Create: `apps/telemetry/cmd/loadgen/main.go`, `tools/bench/node-ingest.mjs` (single file: `node:http` server + `@seatlock/messaging` producer, same endpoint/validation-lite/payload, same topic partitioning), `tools/bench/README.md` (how to run)
- Modify: `.claude/rules/roadmap.md` (Results log)

**Acceptance Criteria:**
- [ ] `loadgen -url http://localhost:3005/v1/events -sessions 2000 -bots 50 -batch 50 -duration 30s -concurrency 64` prints events/s accepted, p50/p95/p99 latency, error count; `-bots` sessions emit hammer-like patterns (so scores can be verified afterwards via gRPC).
- [ ] Both servers run on separate ports against run-scoped topics; results (events/s, p95, CPU/RSS of the server process sampled via `ps`) recorded in the roadmap Results log as numbers, with machine/RAM caveat, one run each at the same concurrency, 3 runs median.
- [ ] After a bot-heavy run, `GetBotScore` for a bot session returns >= 80.

**Verify:** run loadgen against both; paste raw output into the roadmap entry.

**Steps:** write loadgen -> write Node baseline (reuse `libs/messaging` producer and `partitionForKey`; no new deps) -> run, record -> commit `feat(telemetry): loadgen + node baseline + results`.

### Task 9: api-gateway read-through route

**Goal:** `GET /sessions/:sessionId/bot-score` calls telemetry over gRPC (the documented sync hop).

**Files:**
- Modify: `apps/api-gateway/src/...` (new `telemetry` module/controller following the existing waiting-room module pattern; find with `./x find WaitingRoomController`), `apps/api-gateway/package.json` (`@grpc/grpc-js`, `@grpc/proto-loader` only if Nest microservices' gRPC client needs them), `.env.example` (`TELEMETRY_GRPC_URL=localhost:50051`), `apps/api-gateway/CLAUDE.md`

**Acceptance Criteria:**
- [ ] Route validates `sessionId` with `ParseSafeIdPipe` (existing); telemetry down -> 503 (not 500); `found=false` -> 404. Unit spec with the gRPC client faked asserts 200/404/503 mapping. Documented as unauthenticated (no admin auth exists).
- [ ] Contract consumed from `libs/contracts` generated TS (no hand-written types); no raw broker clients added.

**Verify:** `pnpm nx test @seatlock/api-gateway --skip-nx-cache` → pass; live: gateway + telemetry up, `curl /sessions/<bot>/bot-score` -> score from Task 8's run.

**Steps:** failing controller spec -> implement -> pass -> live curl -> commit.

### Task 10: Docs + state

**Goal:** Project docs reflect Phase 7; full check green.

**Files:**
- Modify: `CLAUDE.md` (STATE: Phase 7 done, Exists, Gaps incl. no fencing / single instance / 1h retention rebuild limit / unauthenticated bot-score route; Next: Phase 8 await approval), `.claude/rules/{messaging.md (topic row + no-group note), infra.md (telemetry env/ports), roadmap.md (phase 7 row + closing notes + results), architecture.md (api-gateway reads telemetry gRPC), testing.md (Go tests, `firehose.js` replaced by loadgen since k6 unavailable), conventions.md if layout changed}`, `./x help` if a `telemetry`/`bench` helper added (optional)

**Acceptance Criteria:**
- [ ] `NX_SKIP_NX_CACHE=true ./x check` green including the telemetry project (infra + queues up, record task count).
- [ ] Closing notes list findings made by actually running it, and open items.

**Verify:** `NX_SKIP_NX_CACHE=true ./x check` → all tasks pass.

**Steps:** update docs only with verified facts -> run check -> commit `docs: phase 7 telemetry state and notes`.

---

## Self-review notes
- Spec coverage: ingest (T5), windows/lateness (T2), bot rules (T3), rollups/Postgres (T4/T6), gRPC (T7), api-gateway hop (T9), loadgen/Node baseline/benchmark (T8), docs (T10), partition parity (T1), contract (T0). Rebuild/kill tests in T6.
- Spec deviation: no consumer group (see amendments), applied to the spec in T0.
- Note: `Add` signature takes `nowWallMs` (T2 acceptance).
