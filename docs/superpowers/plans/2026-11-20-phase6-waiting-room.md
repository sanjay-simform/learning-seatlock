# Phase 6 Waiting Room Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers-extended-cc:subagent-driven-development (recommended) or superpowers-extended-cc:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Per-performance FIFO waiting room: rate/concurrency-limited admission, signed admission token gating `POST /holds`, live queue progress.

**Architecture:** Pure `waitingRoomMachine` in `libs/domain`, hosted by `workflow` as a single writer over new Kafka topics (facts = truth, restore by replay), Redis read model in `projector`, token + routes in `api-gateway`, push in `realtime-gateway`. Mirrors the Phase 5 saga host (without effects or decision groups).

**Tech Stack:** NestJS, `@confluentinc/kafka-javascript` via `@seatlock/messaging`, protobuf/buf, Redis, Vitest, node:crypto.

**Spec:** `docs/superpowers/specs/2026-11-20-phase6-waiting-room-design.md`

## Global Constraints

- Follow `.claude/rules/conventions.md`: no default exports, no `any`, `strict` + `noUncheckedIndexedAccess`, broker clients only in `libs/messaging`, Nx tags (`libs/waiting-room-codec` = `type:infra`).
- Topic names exactly `seatlock.waiting-room-commands.v1` (7d) and `seatlock.waiting-room.v1` (retention -1), key = performanceId, every produce passes an explicit `partitionForKey(key, DEV_PARTITION_COUNT)`.
- Groups: `seatlock.workflow.waiting-room`, `seatlock.projector.waiting-room-redis`; realtime-gateway group follows its existing naming.
- `apply` never throws and is set-not-accumulate. Proto field numbers append-only.
- `WAITING_ROOM_ENABLED` default `false`; every new env var goes in `.env.example` and `.claude/rules/infra.md`. `ADMISSION_SECRET` is never committed with a real value; required (>=32 chars) when enabled, api-gateway aborts startup otherwise.
- Existing e2e/specs must keep passing unmodified (gate off by default).
- Every correlationId/causationId/eventId rule holds (use existing codec/envelope helpers).
- Run `./x check` before the final commit; needs `infra` + `queues` up and ports 3002-3004 free.

**User decisions (already made):** "go ahead" on: machine in `workflow`, signed tokens verified in api-gateway, live position via Redis + realtime-gateway.

## Review Focus

- Duplicate `JoinQueue` for the same ticketId (Kafka redelivery) -> still one ticket, one seq (Task 1).
- Tick when capacity is already full or batchSize 0 -> no admissions, no throw (Task 1).
- Expired/tampered/other-performance admission token on `POST /holds` -> 401 (Task 5).
- Workflow SIGKILL mid-queue -> order and admissions identical after restart (Task 7).
- Burst of 50 joins -> admitted order == join order, concurrent admitted never exceeds capacity (Task 7).

---

### Task 1: Waiting-room machine

**Goal:** Pure `decide`/`apply` for join, leave, admit tick.

**Files:**
- Create: `libs/domain/src/lib/waiting-room/types.ts`, `waiting-room.aggregate.ts`, `waiting-room.machine.ts`, `waiting-room.aggregate.spec.ts`
- Modify: `libs/domain/src/index.ts` (export all)

**Acceptance Criteria:**
- [ ] Types per spec §Design: `WaitingRoomInput` (`JoinQueue|LeaveQueue|AdmitTick`), `WaitingRoomEvent` (`QueueJoined|TicketAdmitted|TicketLeft|AdmissionExpired`, all carry `performanceId` + `ticketId`), `WaitingRoomState`, `TicketStatus = 'WAITING'|'ADMITTED'|'LEFT'|'EXPIRED'`.
- [ ] `waitingRoomMachine: Machine<WaitingRoomState, WaitingRoomInput, WaitingRoomEvent>`; also export `activePerformances(state): string[]` (performances with any WAITING/ADMITTED ticket).
- [ ] Spec cases (via `specFor`): first join seq 1, second seq 2; duplicate join `[]`; leave WAITING/ADMITTED -> `TicketLeft`; leave unknown/terminal `[]`; tick admits lowest seq first up to `min(batchSize, capacity - admitted)`; tick expires ADMITTED with `admittedUntilMs <= nowMs` before admitting (freed slot reused in same tick); tick at full capacity `[]`; batchSize 0 `[]`; apply of a duplicated `QueueJoined`/`TicketAdmitted` leaves state equal (set-not-accumulate, `nextSeq = max(nextSeq, seq+1)`).

**Verify:** `pnpm nx test domain` -> all pass, new spec included.

**Steps:**
- [ ] **Step 1:** Write the spec cases above (red).
- [ ] **Step 2:** Implement `decide(state, input): WaitingRoomEvent[]` and `apply(state, event): WaitingRoomState` in `waiting-room.aggregate.ts`; state is immutable-by-convention like `checkout.aggregate.ts`. Admit order = ascending `seq` among WAITING.
- [ ] **Step 3:** Machine + index exports; run domain tests + lint.
- [ ] **Step 4:** Commit `feat(domain): waiting-room machine`.

### Task 2: Contracts + codec + topics

**Goal:** Wire format and topic constants for waiting-room commands/facts.

**Files:**
- Create: `proto/seatlock/v1/waiting_room.proto`, `libs/waiting-room-codec/**` (copy layout of `libs/checkout-codec`: `package.json`, tsconfigs, eslint, vitest, `src/index.ts`, `src/lib/{commands,events,keys}.ts`, `codec.spec.ts`)
- Modify: `libs/contracts/src/index.ts` (export `waiting_room_pb` — Phase 4 bug: unexported pb modules are unreachable), `libs/messaging/src/lib/topics.ts`, `libs/messaging/src/lib/ensure-topics.ts` (+ its spec), `tsconfig.base.json` path alias

**Acceptance Criteria:**
- [ ] `WAITING_ROOM_COMMANDS_TOPIC`, `WAITING_ROOM_TOPIC` exported from `@seatlock/messaging`; `topicSpecs()` creates them with retention 7d / -1.
- [ ] Codec: `encodeWaitingRoomCommand/decodeWaitingRoomCommand` (JoinQueue, LeaveQueue, AdmitTick), `encodeWaitingRoomEvent/decodeWaitingRoomEvent`, `keyForWaitingRoomCommand/Event` (= performanceId). Policy as checkout-codec: unknown envelope type -> `undefined`; known type with malformed payload -> throws `WaitingRoomCodecError`.
- [ ] Round-trip spec for every message type.

**Verify:** `pnpm nx run-many -t test,lint,typecheck --projects=waiting-room-codec,messaging,contracts` -> pass; `buf lint && buf breaking` clean (`./x check` runs them).

**Steps:**
- [ ] **Step 1:** Proto messages mirroring Task 1 inputs/events (append-only numbering) ; regenerate.
- [ ] **Step 2:** Codec round-trip spec (red), implement, green.
- [ ] **Step 3:** Topics + `ensure-topics` spec update.
- [ ] **Step 4:** Commit `feat(contracts,messaging): waiting-room topics and codec`.

### Task 3: WaitingRoomHost

**Goal:** Single-writer host in `workflow`: restore, serial handling, tick loop.

**Files:**
- Create: `apps/workflow/src/app/waiting-room/waiting-room-host.ts`, `ports.ts`, `waiting-room-host.spec.ts`
- Modify: `apps/workflow/src/main.ts`, `apps/workflow/src/app/app.module.ts`/`health.controller.ts` (expose ready partitions + ticket counts), `apps/workflow/CLAUDE.md`

**Interfaces:**
```ts
interface WaitingRoomPorts {
  replayLog(partition: number, onEvent: (e: WaitingRoomEvent) => void): Promise<void>;  // events.v1-style replay from 0; undecodable -> reject
  appendEvents(partition: number, events: readonly WaitingRoomEvent[], meta: EnvelopeMeta): Promise<void>;
  sendTick(tick: AdmitTickInput, partition: number): Promise<void>; // to commands topic, own correlation
}
interface WaitingRoomHostOptions { capacity: number; batchSize: number; admissionTtlMs: number; tickMs: number }
class WaitingRoomHost { restorePartition(p); onPartitionsRevoked(ps); handleMessage(m: Message); startTicking(); stopTicking(); status() }
```

**Acceptance Criteria:**
- [ ] Mirrors `saga-host.ts` (restore replay, `handleMessage` = decode -> decide -> append -> fold); no group headers, no effects.
- [ ] Tick loop: per `setInterval(tickMs)`, for each owned partition and each `activePerformances` entry without an in-flight tick, `sendTick` (nowMs = `Date.now()`, options from env); the in-flight mark clears when that performance's `AdmitTick` is handled. Overlapping interval fires never queue a second tick.
- [ ] Env (validated at startup, ranges in error text): `ADMISSION_TICK_MS` 1000 (50..60000), `ADMISSION_BATCH` 10 (1..1000), `ADMISSION_CAPACITY` 100 (1..100000), `ADMISSION_TTL_MS` 120000 (1000..3600000).
- [ ] Unit spec with fake ports: restore folds replayed facts; join -> `QueueJoined` appended; duplicate join appends nothing; tick message admits per options; one in-flight tick per performance; revoke drops state.
- [ ] `main.ts`: second `PartitionedCommandConsumer` (group `seatlock.workflow.waiting-room`, topic commands only, manual commit semantics as saga), SIGTERM handling as the saga consumer; test-only overrides `WORKFLOW_WAITING_ROOM_TOPIC` / `WORKFLOW_WAITING_ROOM_COMMANDS_TOPIC` / `WORKFLOW_WAITING_ROOM_GROUP_PURPOSE` like the saga ones.

**Verify:** `pnpm nx test workflow -- waiting-room-host` -> pass (unit only; live in Task 7).

**Steps:**
- [ ] **Step 1:** Unit spec (red). **Step 2:** host + real ports (use `replayPartitionToEnd`, same failure-remembering wrapper as `createSagaPorts`). **Step 3:** wire `main.ts`, health. **Step 4:** green + lint + typecheck. **Step 5:** commit `feat(workflow): waiting-room host`.

### Task 4: Redis projection

**Goal:** Read model `wr:*` rebuildable from `waiting-room.v1`.

**Files:**
- Create: `apps/projector/src/app/waiting-room-projection.ts` (+ `.spec.ts`)
- Modify: projector wiring (mirror the `orders-redis` consumer registration), `apps/projector/CLAUDE.md`

**Acceptance Criteria:**
- [ ] Group `seatlock.projector.waiting-room-redis` via `EventConsumer`; undecodable fact is fatal like orders-redis.
- [ ] `QueueJoined` -> `ZADD wr:<perf>:queue seq ticketId` + `HSET wr:ticket:<perf>:<id> status WAITING seq joinedAtMs`; `TicketAdmitted` -> `ZREM` + hash `ADMITTED admittedUntilMs seq`; `TicketLeft`/`AdmissionExpired` -> `ZREM` + status. Applying any fact twice, or a stale one after a later one for the same ticket, leaves terminal status unchanged (a terminal status is never overwritten by WAITING/ADMITTED).
- [ ] Spec with a fake Redis covers duplicate and out-of-order delivery; rebuild-from-zero covered in Task 7.

**Verify:** `pnpm nx test projector -- waiting-room` -> pass.

**Steps:** spec (red) -> implement -> wire -> green -> commit `feat(projector): waiting-room redis projection`.

### Task 5: api-gateway routes + admission gate

**Goal:** Queue endpoints, token sign/verify, gate on holds.

**Files:**
- Create: `apps/api-gateway/src/app/queue.controller.ts`, `admission-token.ts`, `queue-query.service.ts`, specs
- Modify: `apps/api-gateway/src/app/seats.controller.ts` (gate), `command-producer.service.ts` (`sendWaitingRoomCommand`, explicit partition), `app.module.ts`, `apps/api-gateway/CLAUDE.md`

**Interfaces:**
```ts
signAdmissionToken(secret: string, performanceId: string, ticketId: string, untilMs: number): string
verifyAdmissionToken(secret: string, performanceId: string, token: string, nowMs: number): boolean // timingSafeEqual, false on any malformation
```

**Acceptance Criteria:**
- [ ] `POST /performances/:id/queue` -> 202 `{ticketId, correlationId}`; `GET .../queue/:ticketId` -> `{status, position?, admittedUntilMs?, admissionToken?}` (404 unknown; `position = ZRANK+1` while WAITING; token only while ADMITTED and unexpired); `DELETE .../queue/:ticketId` -> 202. All ids through `ParseSafeIdPipe`.
- [ ] Gate: when `WAITING_ROOM_ENABLED=true`, `POST /holds` without a valid `X-Admission-Token` for that performance -> 401; disabled -> behaviour unchanged. Startup fails when enabled with a missing/short `ADMISSION_SECRET`.
- [ ] Specs (fake producer/Redis, `new` controllers per api-gateway CLAUDE.md): valid token passes; expired, tampered signature, token for another performance, missing header, garbage -> 401; gate off -> no header needed; GET returns token only when ADMITTED.

**Verify:** `pnpm nx test api-gateway` -> pass.

**Steps:** specs (red) -> token module -> controller/service -> gate -> green -> commit `feat(api-gateway): waiting-room routes and admission gate`.

### Task 6: realtime push

**Goal:** `queue.progress` / `queue.admitted` / `queue.expired` over Socket.io.

**Files:**
- Modify: `apps/realtime-gateway/src/app/*` (new waiting-room consumer mirroring `realtime-projection.controller.ts` conventions, gateway subscribe messages `queue:subscribe {performanceId}` and `ticket:subscribe {ticketId}`), spec, add `apps/realtime-gateway/CLAUDE.md` only if sibling apps have one.

**Acceptance Criteria:**
- [ ] `TicketAdmitted` emits `queue.progress {performanceId, admittedSeq}` to `queue:<perf>` and `queue.admitted {performanceId, ticketId, admittedUntilMs}` to `ticket:<ticketId>`; `AdmissionExpired` emits `queue.expired` to `ticket:<ticketId>`. No admission token is ever emitted (no secret in realtime-gateway). Subscribe ids validated with the same charset as `ParseSafeIdPipe`.
- [ ] Spec with a fake emitter asserts exact rooms/payloads.

**Verify:** `pnpm nx test realtime-gateway` -> pass.

**Steps:** spec (red) -> implement -> green -> commit `feat(realtime-gateway): waiting-room push`.

### Task 7: Live e2e, k6 script, docs

**Goal:** Prove the claims on the real stack; record phase state.

**Files:**
- Create: `apps/workflow/test/waiting-room.e2e.spec.ts`, `tools/k6/onsale.js`
- Modify: `apps/workflow/test/test-helpers.ts` (only if a helper is reusable), `.env.example`, `.claude/rules/{infra,messaging,roadmap,testing,architecture}.md`, root `CLAUDE.md` § STATE/Gaps, `apps/*/CLAUDE.md` touched above

**Acceptance Criteria (e2e spawns real workflow + projector like `saga.e2e.spec.ts`; run-scoped topics/prefix; poll conditions, never sleep):**
- [ ] 50 joins submitted sequentially -> tickets admitted in exact join order, and the count of ADMITTED never exceeds `ADMISSION_CAPACITY` (sampled from the facts replayed from the run's topic).
- [ ] Admission expiry: with small TTL, an expired ticket's slot is reused by the next WAITING ticket.
- [ ] Workflow SIGKILL mid-queue then restart: waiting order and admitted set equal the pre-kill facts; no ticket admitted twice.
- [ ] Projection rebuild: reset group `waiting-room-redis`, rebuild, `wr:*` equal to before.
- [ ] Gate via the real api-gateway handlers (or token module + Redis state): `GET` yields a token only after admission and `verifyAdmissionToken` accepts it.
- [ ] `tools/k6/onsale.js`: N VUs join, poll GET until a token, then hold; thresholds documented; NOT run (record in roadmap results log as unrun, like oversell).
- [ ] Docs updated: spec Open items copied into root Gaps; roadmap Phase 6 row + closing notes with real numbers from the run; infra env vars; messaging topic table; STATE phase 6 done only after `./x check` is green.

**Verify:** `pnpm nx test workflow` (all specs incl. saga e2e unchanged) and `./x check` -> green.

**Steps:** write e2e (red) -> fix gaps found -> run 3x consecutive -> docs -> `./x check` -> commit `test(workflow): waiting-room e2e` and `docs: phase 6 state`.
