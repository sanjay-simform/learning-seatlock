# Phase 8 Gate Scanning Implementation Plan (DRAFT — do not start before user approval)

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers-extended-cc:subagent-driven-development (recommended) or superpowers-extended-cc:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Offline-tolerant simulated gate scanners with edge dedup and order-independent server reconciliation of duplicate entries.

**Architecture:** Tickets are derived from `OrderConfirmed` and signed (Ed25519) on read. Devices verify offline, queue scan facts, sync them via api-gateway to `seatlock.scans.v1`; a commutative pure fold run as a projector projection (Redis) flags duplicates. No new service or host.

**Tech Stack:** NestJS (api-gateway, projector), TS pure libs (Vitest), protobuf/Buf, Kafka (`libs/messaging`), Redis, `node:crypto` Ed25519.

**Spec:** `docs/superpowers/specs/2026-11-23-phase8-gate-scanning-design.md`

## Global Constraints
- Additive proto only; `buf lint` + `buf breaking` (vs master, `,subdir=proto`) clean. Explicit `partitionForKey` on every produce. No broker clients outside `libs/messaging`. Domain imports no infra (Nx tags).
- Fold `apply` is pure, set-not-accumulate, commutative and idempotent. No secret/key/credential in logs. Gate secret compare = `timingSafeEqual`.
- Live-infra tests: bypass Nx cache (`NX_SKIP_NX_CACHE=true`); assert on state, never logs; no sleeps (poll with timeout). Run-scoped topics/groups.
- Conventions: no default exports, no `any`, conventional commits scoped by Nx project, `./x check` before final commit.

**User decisions (already made):** only "draft it with your defaults" — every design call is the assistant's, unreviewed.

## Review Focus
- Same scan synced twice / batch re-sent after a timeout -> one entry (identity `(gateId, deviceSeq)`).
- Two gates sync in either order -> identical projection state.
- Scan of a ticket whose order was refunded after the manifest was fetched -> accepted offline, flagged `SCANNED_AFTER_REVOCATION` on read.
- Tampered / wrong-performance / truncated / oversized credential -> `REJECTED_INVALID`, never throws.
- Sync batch with out-of-range numbers, >500 scans, bad ids, missing/wrong `X-Gate-Key` -> 400/401, nothing produced.
- Device crash between sync send and ack -> outbox resent, no loss, no double count.

## File Structure
- `proto/seatlock/v1/gate.proto` (new), `saga.proto` (modify) — contracts
- `libs/ticket-credential/` (new, `type:util`) — sign/verify credential
- `libs/domain/src/lib/gate/` (new) — reconciliation fold
- `libs/gate-codec/` (new, `type:infra`) — `TicketScanned` envelope <-> domain
- `libs/gate-scanner/` (new, `type:domain`-pure) — device state machine
- `apps/api-gateway/src/app/{gates.controller,ticket.controller,gate-key.ts}` (new)
- `apps/projector/src/app/gate-projection.ts` (new), `orders-projection.ts` (modify)
- `libs/messaging` `topicSpecs` (modify), `tools/scripts/src/gate-sim.ts` (new), `apps/projector/test/gate-reconcile.e2e.spec.ts` (new)

### Task 1: Contracts and credential lib
**Goal:** `gate.proto`, `OrderConfirmed.seat_ids`, `scans.v1` topic spec, and `libs/ticket-credential`.

**Files:**
- Create: `proto/seatlock/v1/gate.proto`, `libs/ticket-credential/src/lib/credential.ts` (+ `.spec.ts`, `index.ts`, project config)
- Modify: `proto/seatlock/v1/saga.proto` (`repeated string seat_ids = 3;` on `OrderConfirmed`), `libs/messaging/src/lib/topics.ts` (`seatlock.scans.v1`: 6 partitions, `retention.ms=-1`), `libs/contracts/src/index.ts`

**Acceptance Criteria:**
- [ ] `TicketScanned {performance_id, ticket_id, gate_id, device_seq, scanned_at_ms, outcome}` + `ScanOutcome` enum (`UNSPECIFIED=0, ACCEPTED, REJECTED_INVALID, REJECTED_REVOKED, REJECTED_DUPLICATE_LOCAL`).
- [ ] `signTicket(privateKeyPem, performanceId, ticketId): string` and `verifyTicket(publicKeyPem, credential): {performanceId, ticketId} | undefined` (never throws).
- [ ] `buf lint`/`buf breaking` clean; TS regenerated.

**Verify:** `pnpm nx run-many -t test,lint,typecheck --projects=ticket-credential,contracts,messaging` -> pass; `buf breaking` clean.

**Steps:**
- [ ] **Step 1:** Write `credential.spec.ts`: round-trip returns ids; flipped sig byte, wrong key, other-performance payload, truncated, 10KB string, `''`, non-base64 -> `undefined`.
- [ ] **Step 2:** Run -> FAIL. Implement with `node:crypto` `sign(null, ...)`/`verify` (Ed25519); format `v1.<b64url(perf|ticket)>.<b64url(sig)>`; reject length > 300; ids must not contain `|`. Run -> PASS.
- [ ] **Step 3:** Add protos, `buf generate`, topic spec (create-only caveat noted in `messaging.md`). Verify buf.
- [ ] **Step 4:** Commit `feat(contracts): gate scan contract, ticket credential`.

### Task 2: Saga carries seatIds; orders projection stores them
**Goal:** `OrderConfirmed` fact has `seatIds`; order read model exposes `seatIds` and a per-performance revoked set.

**Files:**
- Modify: `libs/domain/src/lib/checkout/{types.ts,checkout.aggregate.ts}` (+spec), `libs/checkout-codec/src/lib/events.ts` (+spec), `apps/projector/src/app/orders-projection.ts` (+spec)

**Acceptance Criteria:**
- [ ] `ReservationConfirmed` input -> `OrderConfirmed {orderId, performanceId, seatIds}` (seatIds from the input, same order).
- [ ] Codec round-trips `seatIds`; an old fact without them decodes to `[]`.
- [ ] Projection writes `order:<id>.seatIds` (JSON array) on `OrderConfirmed`; `OrderRefunded` adds orderId to `order:perf:<performanceId>:revoked`. Both idempotent (set semantics).

**Verify:** `pnpm nx run-many -t test --projects=domain,checkout-codec,projector` (live infra up, `NX_SKIP_NX_CACHE=true`) -> pass.

**Steps:**
- [ ] **Step 1:** Extend aggregate spec: confirm with seats `['A-1','A-2']` -> fact carries them; duplicate input still `[]`.
- [ ] **Step 2:** Extend codec + projection specs (old-fact decode, double-apply no change). Run -> FAIL.
- [ ] **Step 3:** Implement. Existing saga specs must stay green (no behaviour change besides the field).
- [ ] **Step 4:** Commit `feat(workflow): OrderConfirmed carries seatIds`.

### Task 3: Reconciliation fold + codec
**Goal:** Pure commutative fold over scan facts and its wire codec.

**Files:**
- Create: `libs/domain/src/lib/gate/{types.ts,gate.aggregate.ts,gate.aggregate.spec.ts,index.ts}`, `libs/gate-codec/src/lib/*`

**Acceptance Criteria:**
- [ ] `apply(state, fact: TicketScannedFact): GateState`; state per performance -> ticketId -> `{entries: Record<"gateId#deviceSeq", {scannedAtMs}>}`; `ticketView(state, perf, ticketId) -> {status: 'ENTERED'|'DUPLICATE_ENTRY', first, entryCount}`.
- [ ] Only `ACCEPTED` facts create entries; rejects are ignored by the fold.
- [ ] Property: for 3 gates x several scans (incl. same ticket, same timestamp, same gate), every permutation and every doubled delivery gives deeply equal state.
- [ ] Codec: unknown outcome / empty id -> throws `GateCodecError`; unknown envelope type -> `undefined` (checkout-codec policy).

**Verify:** `pnpm nx run-many -t test,lint,typecheck --projects=domain,gate-codec` -> pass.

**Steps:**
- [ ] **Step 1:** Write the permutation + duplicate-delivery specs and the tie-break case (`(scannedAtMs, gateId, deviceSeq)` min). Run -> FAIL.
- [ ] **Step 2:** Implement `apply` (set-not-accumulate, no mutation of input) and `ticketView`; codec mirrors `checkout-codec`. Run -> PASS.
- [ ] **Step 3:** Commit `feat(domain): gate reconciliation fold`.

### Task 4: Scanner device state machine
**Goal:** Pure offline-first scanner with edge dedup, outbox and manifest handling.

**Files:**
- Create: `libs/gate-scanner/src/lib/scanner.ts` (+ `.spec.ts`, `index.ts`)

**Acceptance Criteria:**
- [ ] `createScanner({gateId, publicKeyPem}): Scanner`; `scan(s, credential, performanceId, nowMs) -> [Scanner, ScanOutcome]` never throws, never does I/O.
- [ ] Outcomes: invalid/other-performance credential -> `REJECTED_INVALID`; ticket in manifest revoked set -> `REJECTED_REVOKED`; ticket already ACCEPTED on this device -> `REJECTED_DUPLICATE_LOCAL`; else `ACCEPTED`. Every decision is appended to the outbox with `deviceSeq` = previous + 1.
- [ ] `pendingBatch(s, max)` returns the oldest `max` outbox entries without removing; `acked(s, upToSeq)` removes them; `applyManifest(s, {revoked, generatedAtMs})` ignores a manifest older than the current one.
- [ ] Offline partition scenario in spec: 100 scans with no sync, then batch/ack in two chunks with one lost ack (resend) -> outbox ends empty, seqs unique and gapless.

**Verify:** `pnpm nx test gate-scanner` -> pass.

**Steps:**
- [ ] **Step 1:** Write specs for each outcome, the lost-ack resend, stale manifest. Run -> FAIL.
- [ ] **Step 2:** Implement immutably (state in, state out). Uses `verifyTicket` from Task 1. Run -> PASS.
- [ ] **Step 3:** Commit `feat(gate-scanner): offline scanner state machine`.

### Task 5: api-gateway routes
**Goal:** Tickets, public key, manifest, authenticated sync that produces `TicketScanned` to `scans.v1`.

**Files:**
- Create: `apps/api-gateway/src/app/{ticket.controller.ts,gates.controller.ts,gate-key.ts}` (+ specs)
- Modify: `app.module.ts`, `command-producer.service.ts` (`sendScan()` -> `scans.v1`, key performanceId, explicit partition), `.env.example`, `apps/api-gateway/CLAUDE.md`

**Acceptance Criteria:**
- [ ] Env: `GATES_ENABLED` (`true|false`, default false, else startup error), `GATE_SYNC_KEY` (>=32 chars, required when enabled), `TICKET_SIGNING_KEY` (Ed25519 PEM, required when enabled). Disabled -> the 4 routes 404.
- [ ] `GET /orders/:orderId/tickets` -> `{tickets:[{ticketId,seatId,credential}]}` only when order `CONFIRMED` and not revoked, else 404/409.
- [ ] `GET /gates/public-key`, `GET /performances/:id/gate-manifest` -> `{revoked: ticketIds, generatedAtMs}` (from `order:perf:<id>:revoked` + `order.seatIds`).
- [ ] `POST /gates/:gateId/sync` needs `X-Gate-Key` (`timingSafeEqual`, else 401); body `{performanceId, scans[<=500]}` validated (ids SAFE_ID, `deviceSeq` int >= 1, `scannedAtMs` int within +-30 days of now, outcome enum); 202 + manifest; whole batch rejected (400) on any bad item, nothing produced.

**Verify:** `pnpm nx test api-gateway` -> pass (fake producer/Redis like `gateway.spec.ts`).

**Steps:**
- [ ] **Step 1:** Write specs: auth missing/wrong, each validation failure produces nothing, 500 vs 501 scans, happy path produces N envelopes with explicit partition, disabled -> 404. Run -> FAIL.
- [ ] **Step 2:** Implement; reuse `ParseSafeIdPipe`, `admission-token.ts` style compare, `readAdmissionGate`-style env reader. Run -> PASS.
- [ ] **Step 3:** Commit `feat(api-gateway): gate sync, manifest, tickets`.

### Task 6: Projector gate projection
**Goal:** Fold `scans.v1` into Redis, rebuildable from zero.

**Files:**
- Create: `apps/projector/src/app/gate-projection.ts` (+ spec)
- Modify: `apps/projector/src/app/app.module.ts` (group `seatlock.projector.gate-redis`, topic `scans.v1`), `apps/projector/CLAUDE.md`

**Acceptance Criteria:**
- [ ] Per accepted scan: Redis `gate:<perf>:ticket:<ticketId>` hash `{status, entryCount, firstGateId, firstScannedAtMs}` written by recomputing from a stored entries hash (HSET `entry:<gateId>#<deviceSeq>` = `scannedAtMs`), so a replay or redelivery is a no-op; `DUPLICATE_ENTRY` adds ticketId to `gate:<perf>:duplicates`.
- [ ] Read path `GET /performances/:id/gate-report` (api-gateway) -> `{entered, duplicates:[{ticketId, entries}], scannedAfterRevocation:[ticketId]}`.
- [ ] Rejected-outcome facts are stored for audit counters only, not as entries.

**Verify:** `NX_SKIP_NX_CACHE=true pnpm nx test projector` -> pass.

**Steps:**
- [ ] **Step 1:** Spec: feed scans in 2 orders -> identical Redis hashes; same scan twice -> unchanged; rejected outcome ignored. Run -> FAIL.
- [ ] **Step 2:** Implement via the existing `EventConsumer` + `libs/messaging` Redis helper (no raw client). Run -> PASS.
- [ ] **Step 3:** Commit `feat(projector): gate reconciliation projection`.

### Task 7: Simulator and end-to-end partition proof
**Goal:** `gate-sim` CLI + an e2e proving partition tolerance and order-independent reconciliation on live infra.

**Files:**
- Create: `tools/scripts/src/gate-sim.ts`, `apps/projector/test/gate-reconcile.e2e.spec.ts`

**Acceptance Criteria:**
- [ ] Scenario 1: two gates offline scan the same ticket + 20 distinct tickets each; reconnect gate A then B -> exactly 1 `DUPLICATE_ENTRY`, 40 `ENTERED`/duplicate-consistent; swapped order (fresh run) -> identical report.
- [ ] Scenario 2: ticket revoked (order refunded) after manifest fetched -> accepted offline -> report lists `scannedAfterRevocation`.
- [ ] Scenario 3: projection dropped and group reset -> rebuilt report deep-equals the original.
- [ ] Scenario 4: sync lost ack (resend of the same batch) -> counts unchanged.

**Verify:** `NX_SKIP_NX_CACHE=true pnpm nx test projector` (infra up, run-scoped topics/groups) -> all scenarios pass, 3 consecutive uncached runs.

**Steps:**
- [ ] **Step 1:** Write the e2e (state assertions on Redis/report only). Run -> FAIL.
- [ ] **Step 2:** Implement `gate-sim` as a thin driver over `libs/gate-scanner` + HTTP sync (fetch). Run -> PASS x3.
- [ ] **Step 3:** Commit `test(projector): gate partition e2e`.

### Task 8: Docs, state, full check
**Goal:** Record the phase and verify the workspace.

**Files:**
- Modify: `CLAUDE.md` (STATE: Phase 8 row, Exists, Gaps), `.claude/rules/{roadmap.md (row + closing notes), messaging.md (scans.v1 topic + group), architecture.md (api-gateway writes scans.v1), infra.md (env), event-sourcing.md (gate fold), testing.md}`, `README.md`

**Acceptance Criteria:**
- [ ] `./x check` green uncached (`NX_SKIP_NX_CACHE=true`), task count recorded.
- [ ] Gaps list: shared sync key only, no key rotation, no pre-Phase-8 tickets, clock skew mislabels "first", no web UI, duplicates never acted on.

**Verify:** `NX_SKIP_NX_CACHE=true ./x check` -> exit 0.

**Steps:**
- [ ] **Step 1:** Run check; fix failures. **Step 2:** Update docs with measured numbers only. **Step 3:** Commit `docs: phase 8 state`.

## Dependencies
Task 1 -> 2, 3, 4 (3 and 4 parallel after 1; 2 independent of 3/4) -> 5 (needs 1, 2, 3 codec) -> 6 (needs 2, 3) -> 7 (needs 4, 5, 6) -> 8.

## Self-review notes
Spec coverage: credential (1), seatIds/revocation (2), fold (3), edge dedup/outbox (4), routes/auth/validation (5), projection/rebuild (6), partition + order-independence proof (7), docs (8). `SCANNED_AFTER_REVOCATION` is derived at read time in the gate-report route (Task 6 AC), not stored.
