# seatlock

Event-driven ticketing platform. **Learning project** for real-time + event-driven architecture
(Kafka as event store, single-writer concurrency, CQRS, sagas, Socket.io, Redis Streams).
Nx monorepo, NestJS + one Go service, Next.js frontend.

## STATE

| | |
|---|---|
| Phase | **9 of 9** — scale + chaos — **done, `./x check` green** (`NX_SKIP_NX_CACHE=true ./x check`, 13 affected projects, 41 tasks, 9m18s; measured results + open items in the roadmap Phase 9 Results log: k6 oversell proof PASS (200 VUs, 1 held / 199 rejected), onsale 200/200 admitted, seat profiles theatre/arena/stadium (50k seats needs the 8MB message limit), writer 53 -> ~490 holds/s (in-place apply, hold index, linger 0, coalesced commits), gap D fixed, chaos `tools/scripts/src/chaos.ts` writer-kill/kafka-restart/projector-outage PASS) (Phase 8 — gate scanning — **done, `./x check` green** (`NX_SKIP_NX_CACHE=true ./x check`, 19 projects, 52 tasks, 6m02s). The saga/expiry e2e setup used to time out replaying ~40k events of dev history on `events.v1` (pre-existing: master failed identically); both specs now run on run-scoped events + snapshots topics (`SEAT_WRITER_EVENTS_TOPIC`/`SEAT_WRITER_SNAPSHOTS_TOPIC`, `WORKFLOW_EVENTS_TOPIC`, `PROJECTOR_EVENTS_TOPIC`), workflow tests 77/77 in 211s ) ) (Phase 7 done (`./x check` green, uncached, 16 projects, 11m1s via `NX_SKIP_NX_CACHE=true`, 42 tasks; open items in Gaps) (Phase 6 done — e2e passing, `./x check` green 39 tasks uncached, waiting-room e2e 4 scenarios ~53s; Phase 5 done: saga e2e 11 scenarios ~140s; Phase 4 done; Phase 3 done; Phase 2 done except the k6 oversell proof)) |
| Exists | Nx workspace, 6 services (api-gateway, seat-writer, projector, realtime-gateway) + web, Compose infra, protobuf contracts. Phase 2: snapshot-store, restore-on-assignment replay, idempotency-key dedupe, periodic + revoke-time snapshots (`kill-the-writer` integration test passing). Phase 3: `./x lag` projection-lag measurement; Postgres and Redis now run as independent consumer groups (`seatlock.projector.seatmap-postgres`/`-redis`, via a new `EventConsumer` primitive in `libs/messaging`, not Nest's Kafka transport — see `docs/specs/phase-3-independent-projections.md`), each provably rebuildable from zero without disturbing the other (`AdminClient.deleteGroups` + retry, proven by `apps/projector/test/independent-projections.integration.spec.ts` — also the projector's first-ever integration test). Phase 4: `WorkQueue` in `libs/messaging` (RabbitMQ topology, delayed-exchange retry backoff, DLQ), `apps/workflow` (arms hold-expiry timers, issues `ExpireHold`, `log` notifications), hold TTL (`HoldSeats.ttlSeconds` / `SeatsHeld.expiresAtMs`), `ensureTopics`, `./x dlq`; e2e expiry test incl. workflow restart passes. Phase 5: checkout saga machine (pure, `libs/domain/src/lib/checkout`) + `libs/checkout-codec`; saga host in `workflow` (stateful single writer over `events.v1` + `saga-commands.v1`, facts to `seatlock.saga.v1`, one decision = one fact group via `x-saga-group-*` headers, restore replays saga.v1 and re-emits owed effects); mock PSP (tokens `tok_ok`/`tok_decline`/`tok_flaky`/`tok_timeout`/`tok_lost`/`tok_slow`/`tok_dup`/`tok_refund_fail`) on RabbitMQ `payment.charge`/`payment.refund`/`payment.timeout` + refund dead-letter -> `RefundGaveUp`; `ConfirmReservation`/`CancelPerformance` + `SOLD`/`CANCELLED` seats; api-gateway orders/cancel routes + server-minted `holdId`; order read model (group `seatlock.projector.orders-redis`, Redis `order:<id>`); multi-topic `PartitionedCommandConsumer` (rebalance-safe). Phase 6: pure waiting-room machine (`libs/domain/src/lib/waiting-room`) + `libs/waiting-room-codec`; topics `seatlock.waiting-room-commands.v1` (inputs) / `seatlock.waiting-room.v1` (facts); `WaitingRoomHost` in `workflow` (group `seatlock.workflow.waiting-room`, in-host `ADMISSION_TICK_MS` loop sending `AdmitTick` through the commands topic); projector Redis projection `wr:*` (group `seatlock.projector.waiting-room-redis`); api-gateway `POST/GET/DELETE /performances/:id/queue` + HMAC admission token required by `POST /holds` when `WAITING_ROOM_ENABLED=true`; realtime-gateway `queue.progress`/`queue.admitted`/`queue.expired` + `QueueGateway` subscribe handlers; `tools/k6/onsale.js` (not run). Phase 7: `apps/telemetry` (Go 1.24, franz-go, pgx, grpc; own `go.mod`): HTTP ingest :3005 `POST /v1/events` -> `seatlock.telemetry.v1` (key `sessionId`, 3 partitions, 1h retention; explicit partition via FNV-1a parity with TS `partitionForKey`, golden vectors shared in `libs/messaging/src/lib/partition-key.golden.json`); per-partition event-time tumbling windows (10s, lateness 5s, watermark per partition) -> one-tx `Flush` of rollups + bot scores + progress checkpoint into Postgres (telemetry-owned tables, NO consumer group; checkpoint table `telemetry_progress`; SET-not-ADD upserts; `telemetry_rollups` PK includes partition, summed on read); bot rules `HIGH_RATE`/`HOLD_WITHOUT_VIEW`/`UNIFORM_TIMING`; gRPC `TelemetryQuery` :50051 `GetBotScore`/`GetRollups`; api-gateway `GET /api/sessions/:sessionId/bot-score` (grpc-js + generated descriptor, 2s deadline, 404/503/400/502 mapping); Go `cmd/loadgen` + Node baseline (`tools/scripts/src/bench-node-ingest.ts`, `tools/scripts/bench-ingest.sh`); benchmark (roadmap Results log): Go ~360k ev/s vs Node ~44k ev/s, ~1.77x per measured core, with asymmetries listed there. Phase 8: ticket credential lib `libs/ticket-credential` (Ed25519, `v1.<b64url(performanceId|ticketId)>.<sig>`, tickets derived from `OrderConfirmed`, never stored; `ticketId` = `orderId:seatId`); `OrderConfirmed.seatIds` (additive proto, `buf breaking` clean) + order read model `seatIds` + per-performance revoked set (`OrderRefunded`); topic `seatlock.scans.v1` (`TicketScanned`, key `performanceId`, 6 partitions, infinite); pure commutative gate fold `libs/domain/src/lib/gate` + `libs/gate-codec`; `libs/gate-scanner` offline device machine (local dedup, outbox with `deviceSeq`, manifest revocation); api-gateway gate routes behind `GATES_ENABLED` (`GET /orders/:orderId/tickets`, `GET /gates/public-key`, `GET /performances/:id/gate-manifest`, `POST /gates/:gateId/sync`, gate-report; `X-Gate-Key` = `GATE_SYNC_KEY`); projector group `seatlock.projector.gate-redis` -> Redis `gate:<perf>:*` (atomic Lua min-merge, no accumulating counters, rebuilt from zero); `tools/scripts/src/gate-sim.ts` scanner simulator (manual run against a live gateway only, not in the e2e); `apps/projector/test/gate-reconcile.e2e.spec.ts` 7 scenarios (partition + order independence, revocation, rebuild from zero, lost ack, tampered credential, tie-break and min-merge, both mutation-checked): 3 consecutive uncached projector passes 105/100/99s, post-review-fix run 98s. |
| Gaps | k6 oversell proof (Task 9 of Phase 2) not yet run — k6 binary unavailable in this environment. Open items (see roadmap closing notes): restore rejection only on stderr, `ensureTopics` can't alter existing topics, `EventConsumer.stop()` doesn't drain; (A) hold stuck forever on a `NOT_YET_EXPIRED` rejection (workflow clock stepping backwards / early broker delivery) or an `ExpireHold` produce dead-lettered — re-arm fix awaits user decision (likewise a dead-lettered `payment.timeout` -> saga-commands produce leaves an order `PENDING_PAYMENT` until the next restore re-arms the timer); (D) FIXED in Phase 9: restore now rebuilds idempotency keys from replayed `SeatsHeld`/`SeatsHeldRejected` (also: retry with the same `Idempotency-Key` after expiry is dropped by the writer's cache — residual of old item B, see api-gateway CLAUDE.md; old items B `holdId`==idempotency key and C `::` in performanceId were fixed in Phase 5). Phase 5: no producer fencing — Kafka transactions are blocked by the Compose broker's advertised listener `localhost:19092` (unreachable from inside the container), so a zombie second saga owner is possible (same class as seat-writer); saga restore replays `saga.v1` from 0, no snapshots (restore time grows and must stay well under the ~300s rebalance timeout — add snapshots when it hurts); e2e runs leave ~11 performances per run in `events.v1` (infinite retention) and uncleaned Redis/Postgres rows; web has no checkout UI; no admin auth on cancel; client-chosen `amountCents` is never checked against a price (no price catalog, only `priceTierId`); `paymentToken` is stored in `saga.v1` (`CheckoutStarted`) — fine for mock tokens, a real PSP needs a token reference; a late charge whose `PaymentResult` is lost after the refund answered `NOT_CHARGED` leaves the order FAILED with money taken (needs PSP reconciliation); a stuck-refund resume reuses the `PAYMENT_UNKNOWN` refundId, so a real PSP caching by idempotency key could replay `NOT_CHARGED` (use a fresh refundId before a real PSP). Phase 6: no producer fencing on `waiting-room.v1` (same class); waiting-room restore replays `waiting-room.v1` from 0, no snapshots; no per-IP/user rate limits on join; admission token not client-bound and valid until its `untilMs` even after LEFT/EXPIRED; admitted-idle users hold a slot until TTL (early release only via `DELETE`); terminal tickets stay in host state and Redis forever (memory grows per ticket; a tick is O(tickets of that performance)); the host admits with `max(tick.nowMs, Date.now())`, so a stale queued tick cannot admit lapsed deadlines (a tick handled late still stamps admission at handle time, which is correct); k6 `tools/k6/onsale.js` written NOT run (k6 unavailable); no Nest app-boot/HTTP test for the new api-gateway/realtime-gateway DI and routes; realtime-gateway has no live socket test (`fromBeginning` replay on group reset); waiting-room e2e projector joins the shared seatmap-postgres/seatmap-redis/orders-redis groups (pre-existing saga e2e pattern; fix = single `PROJECTOR_GROUP_SUFFIX` env). Phase 7: single telemetry instance, no producer fencing; idle flush is wall-clock dependent (a replay can differ from the original after one); 1h topic retention => rollups older than 1h cannot be rebuilt, and a restart whose checkpoint is outside the log fails loudly; ingest + gRPC unauthenticated, plaintext, bound to all interfaces, no rate limit (anyone can POST events under a victim sessionId and push its bot score; harmless until something acts on scores); `X-Forwarded-For` trusted/spoofable, `ipHash` is unsalted sha256/16 hex = pseudonymous only; no TTL on `telemetry_rollups`/`telemetry_bot_scores`; `./x lag` cannot see telemetry (no group); ingest session-id charset allows a leading `_`/`-` that the gateway's SAFE_ID rejects (ingestible, but the bot-score route 400s); a topic recreated and already past the checkpoint resumes mid-log silently (tiny window); no Nest app-boot / real grpc-js client test for the gateway route; k6 `firehose.js` replaced by the Go loadgen (k6 still unavailable; Phase 2 oversell + Phase 6 onsale k6 still not run); Node baseline not typechecked. Phase 8 review: gate identity `(gateId, deviceSeq)` assumes one device per gateId and a seq that never resets (shared-gateId lanes or a reset device hide duplicate entries and undercount rejections; fix = device/boot id in the identity); one performance per device session; sync body of 500 scans with 129-char ticket ids can exceed Express's 100kb JSON limit (413, the device retries the same batch); a rogue producer on `scans.v1` can crash-loop all projections (GateCodecError is fatal by policy) and unvalidated ids reach projector Redis keys; every sync recomputes the full manifest (SMEMBERS, up to 50k ids); pre-Phase-8 CONFIRMED orders return 200 with `tickets: []`; the chain ReservationConfirmed -> OrderConfirmed.seatIds -> order hash -> tickets route is covered link-by-link with fakes only (gate e2e seeds orders directly). Rollout: projector BEFORE workflow (an old projector drops `seatIds` until `orders-redis` is rebuilt). Deploy seat-writer before workflow/api-gateway; never roll seat-writer back past Phase 5 (messaging.md gotchas). `./x up/down/trace/logs/topics/replay` are documented in `./x help` and `.claude/rules/event-sourcing.md` but not implemented — only `map/task/find/callers/body/check/lag/dlq` exist; a `./x replay <group>` CLI wrapping `deleteConsumerGroup` is a nice-to-have deferred, not blocking. Phase 8: shared gate key only (not bound to `gateId`, no per-device auth); no key rotation (single Ed25519 key, single sync key); no tickets for pre-Phase-8 orders (`OrderConfirmed` without `seatIds`); device clock skew can mislabel which scan was `first` (duplicate flag unaffected); no web UI for gates; duplicates are only reported, never acted on; manifest and gate-report truncation caps (50000) are partial (a truncated report's `scannedAfterRevocation` is partial, and above the cap the `entered` subset is arbitrary); revoked set unbounded, no TTL; `scannedAfterRevocation` means entered AND currently revoked (not revoked-before-scan); projection Lua outcome compare is locale-dependent string compare (use a rank map); gate-report reads are not a consistent snapshot and `HVALS` on the scans hash is unbounded; `GET /orders/:orderId/tickets` is unauthenticated (capability = orderId); no Nest app-boot / HTTP-level test for the gate routes; gate-sim not exercised by the e2e and does not validate `res.accepted`; `ensureTopics` now runs unconditionally at api-gateway startup, so a broker outage fails boot; a sync that fails mid-batch leaves a partial batch produced (device retries, deduped by `(gateId, deviceSeq)`); the gate e2e projector joins the shared seatmap/orders groups (existing pattern); `API_GATEWAY_SCANS_TOPIC` etc. are test-only and not in `.env.example`; no producer fencing on `scans.v1`. |
| UI | **Phase 7.5 done (UI parity)**: web now covers every phase 1-7 feature (event list, live seat map, hold+countdown, waiting room, test-card checkout, order saga tracker, ops: bot score + cancel); new `GET /performances`; telemetry proxied via Next rewrite. Verified live in a browser: hold, pay ok, decline, queue admit, cancel, bot score. NOT verified: waiting-room gate-on 401 path, phone viewport, refund/stuck-refund screens. See `apps/web/CLAUDE.md`. |
| Next | Nothing scheduled (all 9 phases done). Open items from Phase 9: writer restore ~40-50s with ~290k seats on its partitions; one projector group drains ~15x slower than the other after a burst; `EventConsumer` still commits per message; `CancelPerformance` still scans the partition; chaos not covering Redis/Postgres/RabbitMQ restarts. |

Phase roadmap: `.claude/rules/roadmap.md`. Update this table at every phase boundary.

## HARD RULES — non-negotiable

### 1. Search protocol (in this order, never skip a rung)
1. **`ripwire`** — ALL structural context gathering. Symbols, callers, architecture, "where is X",
   "what breaks if I change Y". Start cold with `./x map`.
2. **`rg`** (ripgrep) — literal strings/regex only, when you already know the exact text.
3. **`grep`/`find`** — FORBIDDEN as a leading command. A hook blocks them.
   Use `rg --files -g '<glob>'` instead of `find`. Piped filtering (`docker ps | grep x`) is allowed.

`./x find <term>` does 1→2 automatically. Prefer it. Other wrappers: `./x task "<change>"`
(ranked signatures for what you are about to edit), `./x callers <Sym>`, `./x body <Sym>`.

Two facts that cost tokens if forgotten:
- Always pass **`--legend=compact`** to a direct `ripwire` call — the default legend is ~3-5KB of
  prose per call. `./x` already does this.
- ripwire does **not** index dot-directories, so `.claude/rules/*` is invisible to `./x find`.
  The routing table below is the only way to reach them.

### 2. Architecture invariants (see `.claude/rules/architecture.md` before changing any)
- Kafka is the ONLY source of truth. Postgres and Redis hold **derived** state — always rebuildable.
- Seat writes go through `seat-writer` ONLY. One consumer owns a partition; it is the single writer.
- No service calls another synchronously except the documented gRPC hops. Everything else is events.
- No raw Kafka/AMQP/Redis client outside `libs/messaging`. No exceptions.
- Domain layer imports no infrastructure. Nx tags enforce this in lint.
- Every command and event carries `correlationId` + `causationId` + `eventId`.

### 3. Never
- Add a hosted/SaaS dependency. Everything self-hosted + OSS (exception: SMTP + FCM for notifications).
- Add an observability stack (Grafana/Prometheus/OTel). Debugging is NDJSON logs + `./x` scripts.
- Introduce an abstraction with one implementation, or config for a value that never changes.
- Claim something is verified without running it.

## CONTEXT ROUTING — read only what the task needs

| Working on | Read |
|---|---|
| Any architecture change | `.claude/rules/architecture.md` |
| Why a tech was chosen / rejected | `.claude/rules/decisions.md` |
| Topics, queues, headers, partitioning | `.claude/rules/messaging.md` |
| Aggregates, events, snapshots, replay | `.claude/rules/event-sourcing.md` |
| Naming, file layout, Nx tags, style | `.claude/rules/conventions.md` |
| Tests, k6, how to prove a claim | `.claude/rules/testing.md` |
| Compose, ports, env, RAM tuning | `.claude/rules/infra.md` |
| Phase scope | `.claude/rules/roadmap.md` |
| A specific service | that app's own `CLAUDE.md` |

Do NOT read all of these. Read the row that matches, then `./x map` for code.

## STACK

Nx · pnpm · Node 24 · NestJS · Next.js (App Router, Tailwind, shadcn/ui, TanStack Query, Zustand)
· Go 1.24 (franz-go) · Kafka KRaft · RabbitMQ · Redis 8 · Postgres (TypeORM) · Protobuf + Buf
· Socket.io + Redis adapter · Vitest · k6 · pino · jose · Docker Compose

Kafka client: Nest transport for consumers, `@confluentinc/kafka-javascript` in `seat-writer`.
RabbitMQ: Nest RMQ transport + amqplib topology bootstrap.

## SERVICES (6 + web)

| Service | Owns |
|---|---|
| `api-gateway` | REST + OpenAPI, auth, command dispatch to Kafka |
| `seat-writer` | Single-writer command processor, in-memory state, snapshots |
| `projector` | All read-model consumers (Postgres + Redis) |
| `workflow` | Saga orchestrator, timers, hold expiry |
| `realtime-gateway` | Socket.io + Redis adapter, no business logic |
| `telemetry` (Go) | Firehose ingestion, windowed aggregation, bot rules |
| `web` | Next.js |

## COMMANDS

```
./x help            # everything below, always current
./x map             # ripwire architecture map — START HERE when cold
./x find <term>     # ripwire, falling back to rg
```

Constraint: ~6GB usable RAM. Never run all services at once — use Compose profiles.
