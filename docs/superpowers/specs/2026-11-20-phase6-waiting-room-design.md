# Phase 6 — waiting room (design)

Roadmap: tokens, live queue position, rate limiting, backpressure, fairness. User approved the
direction ("go ahead" on the proposal below); no further questions were asked. Every choice below
is the author's call and can be revised.

## Intent
During an on-sale burst, users join a per-performance FIFO queue and are admitted at a controlled
rate and concurrency. Only admitted users can `POST /holds`. Protects seat-writer (backpressure),
orders arrivals (fairness), shows live position. Learning goal: a second event-sourced single
writer (after seat-writer and the saga) whose state is derived from its own fact log.

## Goals / non-goals
Goals: strict FIFO by server-assigned `seq`; admission rate (`ADMISSION_BATCH` per tick) and
concurrency cap (`ADMISSION_CAPACITY` admitted-and-unexpired tickets); admission expiry frees a
slot; restart mid-queue keeps order and admissions; stateless admission token verified by
api-gateway; live progress over Socket.io; rebuildable Redis read model.
Non-goals: web UI (web has no checkout UI either), per-user/IP rate limiting, auth, k6 run (k6
unavailable here; `tools/k6/onsale.js` is written but not run), multi-performance priority.
Anti-goal: gating that breaks existing flows when disabled — `WAITING_ROOM_ENABLED` defaults false.

## Design
**Machine** `waitingRoomMachine` (`libs/domain/src/lib/waiting-room`, pure `{initial, decide, apply}`),
state = per performance `{nextSeq, tickets: {ticketId: {status, seq, admittedUntilMs?}}}`.
Inputs: `JoinQueue{performanceId,ticketId,nowMs}`, `LeaveQueue{performanceId,ticketId}`,
`AdmitTick{performanceId,nowMs,capacity,batchSize,admissionTtlMs}`. Facts: `QueueJoined{seq,joinedAtMs}`,
`TicketAdmitted{seq,admittedUntilMs}`, `TicketLeft`, `AdmissionExpired`. `AdmitTick` first expires
ADMITTED tickets with `admittedUntilMs <= nowMs` (seq order), then admits
`min(batchSize, capacity - stillAdmitted)` lowest-seq WAITING tickets. Duplicate join / unknown or
already-terminal leave -> `[]`. `apply` is set-not-accumulate (producer retries can duplicate a fact).
Terminal tickets stay in state (so a replayed `JoinQueue` cannot re-queue); memory grows per ticket.

**Host** (`apps/workflow/src/app/waiting-room/`): `WaitingRoomHost`, own group
`seatlock.workflow.waiting-room`, `PartitionedCommandConsumer` over `seatlock.waiting-room-commands.v1`.
Restore = replay `seatlock.waiting-room.v1` partition from 0 (no snapshots). No effects, so no
decision-group headers: every fact is an independently valid transition, a partial tick is harmless.
Ticks: a host `setInterval` (`ADMISSION_TICK_MS`) sends `AdmitTick` to the host's own commands topic for
each owned performance that has WAITING or ADMITTED tickets and no tick in flight; it goes through
the consumer's serial chain, so no race with joins. Clock = host clock, carried in the command.

**Topics** (key performanceId, 6 partitions, co-partitioned): `seatlock.waiting-room-commands.v1`
(7d), `seatlock.waiting-room.v1` (infinite, facts).

**api-gateway**: `POST /performances/:id/queue` -> 202 `{ticketId}` (server-minted `newId()`; the
ticketId is a bearer capability like holdId); `GET /performances/:id/queue/:ticketId` -> `{status,
position?, admissionToken?, admittedUntilMs?}` from Redis, signing a token only while ADMITTED;
`DELETE` -> `LeaveQueue`. Token = `${ticketId}.${untilMs}.${hmacSha256Hex}` over
`performanceId.ticketId.untilMs` with `ADMISSION_SECRET` (node:crypto, no jose: sign and verify both
live in api-gateway). `POST /holds` requires header `X-Admission-Token` when enabled: 401 if
missing/invalid/expired.

**Projector**: group `seatlock.projector.waiting-room-redis`; Redis `wr:<perf>:queue` zset
(ticketId, score seq; WAITING only) + `wr:ticket:<perf>:<ticketId>` hash `{status, seq,
admittedUntilMs}`. Position = `ZRANK + 1`. Idempotent set operations.

**realtime-gateway**: consumes `waiting-room.v1`; `TicketAdmitted` -> `queue.progress{admittedSeq}`
to room `queue:<perf>` (O(1) broadcast per admission) and `queue.admitted` to room `ticket:<id>`;
`AdmissionExpired` -> `queue.expired` to `ticket:<id>`. Client position upper bound =
`mySeq - admittedSeq` (leavers ahead are not subtracted; `GET` is exact). ponytail: upper bound, exact
push per ticket is O(n) per tick.

## Approaches considered
A (chosen) event-sourced machine in `workflow` + Kafka facts — matches decision 17 style, replayable,
fairness is a pure unit test. B Redis sorted-set queue in api-gateway — simplest, but Redis becomes
source of truth (violates invariant 1). C extend the saga machine — unrelated lifecycle, bloats it.

## Open items (carried to Gaps)
No producer fencing (same as saga); restore replays from 0; no per-IP limits; token is not bound to a
client; admitted-but-idle users hold a slot until TTL (no early release except `DELETE`).
