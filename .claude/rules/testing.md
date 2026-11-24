# Testing

Vitest everywhere. Three layers, each with a distinct job. If a claim about behaviour has no test,
it is not a claim — it is a guess.

## 1. Aggregate specs (`libs/domain`) — the primary layer

Pure given/when over events, using the generic `specFor` helper in
`libs/domain/src/testing/machine-spec.ts` (every aggregate exposes `{initial, decide, apply}`,
so one helper covers all of them — seat-map today, saga/waiting-room later). No infra, no mocks,
no DI, milliseconds to run.

```ts
const events = specFor(seatMapMachine)
  .given([seatsHeldEvent({ seatIds: ['A-12'], holdId: 'h1' })])
  .when(holdSeatsCommand({ seatIds: ['A-12'], holdId: 'h2' }));

expect(events).toEqual([{ type: 'SeatsHeldRejected', reason: 'SEAT_NOT_AVAILABLE', ... }]);
```

Every rejection path needs a spec. Oversell is prevented here first and proven under load later.

## 2. Integration / e2e (`apps/*/test`)

Runs against **live Compose infra** (`./x up infra`), not Testcontainers. Real Kafka, Redis,
Postgres. Covers what only breaks in the real thing:

- command → event → projection → read model, end to end
- checkout saga (`apps/workflow/test/saga.e2e.spec.ts`): spawns real seat-writer + projector + workflow, 11 scenarios
  (payment ok/decline/flaky/timeout/lost/slow/dup, workflow SIGKILL mid-order, 20-order mass refund, stuck refund + DLQ
  requeue). Run: `pnpm nx test workflow` (needs `infra` + `queues` up, ports 3002-3004 free). ~140s for the file, ~38s of it the
  retry-exhaustion scenario; events/snapshots topics are run-scoped (`SEAT_WRITER_EVENTS_TOPIC`, `SEAT_WRITER_SNAPSHOTS_TOPIC`, `WORKFLOW_EVENTS_TOPIC`, `PROJECTOR_EVENTS_TOPIC`), so setup never replays dev history; commands.v1 is still shared.
- waiting room (`apps/workflow/test/waiting-room.e2e.spec.ts`): spawns real workflow + projector on run-scoped topics/groups
  (empty sink topic stands in for events.v1, so no shared history replay), 4 scenarios (FIFO + backpressure over 50 joins, admission expiry,
  workflow SIGKILL mid-queue incl. duplicate join, frozen read model + projection rebuild from zero). Run:
  `pnpm nx test workflow --skip-nx-cache` (needs `infra` + `queues` up, ports 3002/3003 free). ~53s for the file. Asserts on facts replayed
  from the run topic and Redis `wr:*` state, not logs; does not import api-gateway (token covered by its unit specs).
- gate reconciliation (`apps/projector/test/gate-reconcile.e2e.spec.ts`): spawns real projector + api-gateway (run-scoped scans topic + gate
  group, private events/saga/waiting-room topics), in-test `libs/gate-scanner` devices, orders seeded into Redis. 7 scenarios: partition
  (A-then-B == B-then-A report), revocation after manifest, lost-ack resend, tampered credential, rebuild from zero (keys + report identical).
  Run: `NX_SKIP_NX_CACHE=true pnpm nx test projector` (ports 3000/3002 free). ~38s for the file (projector target ~98-105s uncached). The projector vitest config sets `fileParallelism: false` (both spawning specs use port 3002) and `tools/scripts` is now typechecked (`@seatlock/scripts:typecheck`, incl. the Node bench baseline). Tie-break and min-merge scenarios were mutation-checked (unconditional HSET + deviceSeq-before-gateId comparison make them fail). CLI twin: `tools/scripts/src/gate-sim.ts`.
- replay: drop a read model, reset the group, rebuild, assert identical state
- redelivery: publish the same event twice, assert the projection is unchanged
- writer restart mid-flight: assert no oversell and no lost command

Isolation: each test run gets a unique topic/keyspace prefix from `TEST_RUN_ID`, so runs never
collide and cleanup is a prefix drop.

## 3. Load / concurrency (`tools/k6`)

k6 scenarios, parameterised by `SEAT_PROFILE` (`theatre` | `arena` | `stadium`):

| Scenario | Proves |
|---|---|
| `oversell.js` | N users, 1 seat → exactly 1 success, N-1 rejections. **The** correctness test |
| `onsale.js` | burst arrival → waiting-room admission, queue fairness, latency percentiles |
| `firehose.js` | telemetry throughput, Go vs Node comparison — NOT written; replaced by the Go `apps/telemetry/cmd/loadgen` (k6 unavailable), see roadmap Results log |
| `lag.js` | projection lag under sustained write load |

Record results in the phase's section of `roadmap.md`. Numbers, not adjectives.

## Go (`apps/telemetry`)

`go test ./...` via Nx (`parallelism:false`). Unit: `window`, `botrules`, `partition` (golden vectors), `ingest`, `grpcapi`, `logx`. Live integration (`internal/store/store_integration_test.go`,
`test/rollup_integration_test.go`): run-scoped topic `seatlock.telemetry.test.<runid>` + schema `t_<runid>`; endpoints from `internal/testenv` (env, else the `.env.example` dev defaults);
infra down = loud failure, never skip. Covers restart-equivalence (no double count / partial overwrite), rebuild-from-log identical, resume below log start fails loudly, duplicate record,
idle flush, checkpoint advance past late/unknown records, atomic flush. ~45s with `-race`. Nx caches the target: use `NX_SKIP_NX_CACHE=true` / `--skip-nx-cache` for live results.
Throughput: `tools/scripts/bench-ingest.sh` (Go vs Node baseline); numbers in the roadmap Results log.

- seat-writer specs (`apps/seat-writer/test`): `snapshot-recovery` and `kill-the-writer` use run-scoped events + snapshots topics (`runTopics()` in `test-helpers.ts`, passed to the writer as `SEAT_WRITER_EVENTS_TOPIC` / `SEAT_WRITER_SNAPSHOTS_TOPIC`; `snapshot-store` reads its topic at import time, so the specs set the env then `await import` it). The shared dev topics accumulate load-test history (snapshots.v1 partition 0 reached 527MB, restore ~60s) and made the specs time out; with private topics `kill-the-writer` takes ~34s instead of ~185s. commands.v1 is still shared, so the developer's own writer must be stopped (ports 3004).
- chaos (`tools/scripts/src/chaos.ts`, manual, not in `./x check`): `writer-kill`, `kafka-restart`, `projector-outage` against the live dev stack; asserts events.v1 truth + Redis convergence. Results in the roadmap Results log (Phase 9).

## Rules

- Never assert on log output as a substitute for asserting on state.
- Never `sleep` to wait for an async effect. Poll a condition with a timeout, or use the
  `./x await-projection` helper.
- A flaky test is a broken test. Fix the race or delete the test — never retry it.

## Spawning a real service inside a test — gotchas found by actually running this

`kill-the-writer.spec.ts` establishes the pattern (spawn the real binary, poll `/health`, kill,
restart). Extending it (`apps/projector/test/independent-projections.integration.spec.ts`) surfaced
three more, not caught by typecheck:

- A test that itself runs under `nx run <project>:test` and then spawns `nx run <project>:serve`
  must strip `NX_*` env vars before spawning — Nx's recursive-task-invocation guard otherwise
  refuses the nested `serve` call as if it were an actual loop.
- Spawn the `nx` binary directly (`node_modules/.bin/nx run <project>:serve`), not `pnpm nx serve
  ...` — `pnpm` isn't a reliable process-tree root, and `nx`'s own serve executor spawns a further
  nested worker; signalling only the top-level process can leave that worker orphaned (it keeps
  answering `/health` with stale config, corrupting the next run). Use `detached: true` and kill
  the whole process group via the negative pid.
- A SIGKILLed consumer's group answers `deleteGroups` with "group is not empty" until its
  `session.timeout.ms` elapses (librdkafka default 45s; `libs/messaging` group consumers now set 6s) — set a short explicit session timeout and
  retry the delete instead of assuming a kill makes a group immediately deletable.
- Saga e2e lessons: assert exactly-once on the **saga facts** (replayed from the run's saga topic once the
  saga group's lag is 0), not on the mock PSP's per-process ledger — it resets on a workflow restart and cannot see a
  double charge across one. "Exactly once" counters must be real (the PSP counters never incremented until review
  caught it; now `chargeRequests`/`chargeCount`). Files outside the tsconfig were never typechecked:
  `apps/workflow/tsconfig.spec.json` now covers `test/`. `apps/workflow/vitest.config.mts` sets `fileParallelism: false`
  because specs spawn services on fixed ports (Nx `parallelism:false` only serializes Nx tasks, not files in one task).
  Saga topics are run-scoped via `WORKFLOW_SAGA_TOPIC` / `WORKFLOW_SAGA_COMMANDS_TOPIC` (+ `WORK_QUEUE_PREFIX`).
- **Nx caches live test targets.** A plain re-run of an unchanged `pnpm nx test workflow` (or `./x check`) replays cached output and proves
  nothing about live infra. Bypass with `--skip-nx-cache` or `NX_SKIP_NX_CACHE=true`; the waiting-room runs 2-3 were cache hits until this was noticed.
- Known deviation: the waiting-room e2e projector still joins the shared `seatmap-postgres`/`seatmap-redis`/`orders-redis` groups (same as the
  saga e2e); a SIGKILLed test projector lingers ~6s in them if a live projector runs. Fix later with a single `PROJECTOR_GROUP_SUFFIX` env.
- `./x check` = lint + typecheck + test on affected projects. Run before every commit. "test"
  includes the live integration specs (messaging WorkQueue/ensure-topics/replay, projector,
  workflow, seat-writer), so it needs Compose `infra` + `queues` up and ports 3002-3004 free.
  The projector/workflow/seat-writer `test` targets set Nx `"parallelism": false` (their package.json):
  they spawn services on fixed ports, so Nx runs each alone, never alongside another task.
