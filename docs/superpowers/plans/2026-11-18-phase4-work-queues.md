# Phase 4 — Work Queues Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers-extended-cc:subagent-driven-development (recommended) or superpowers-extended-cc:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A held seat frees itself after its TTL via RabbitMQ delayed message → `ExpireHold` command → single writer → `HoldExpired`, with `log`-driver notifications, retry backoff and a DLQ.

**Architecture:** `HoldSeats` gains a TTL; `seat-writer`'s pure aggregate gains `ExpireHold`/`HoldExpired`. A new stateless `workflow` app consumes `events.v1`, arms a timer on `seatlock.delayed` per `SeatsHeld`, and on fire produces `ExpireHold` to `commands.v1`. A `WorkQueue` primitive in `libs/messaging` owns all amqplib code (topology, publish, consume with delayed-exchange retry, DLX → DLQ).

**Tech Stack:** NestJS, protobuf/Buf, `@confluentinc/kafka-javascript` (via `libs/messaging`), `amqplib`, RabbitMQ 4 + delayed-message plugin, Vitest, TypeORM, ioredis.

**Spec:** `docs/superpowers/specs/2026-11-18-phase4-work-queues-design.md`

## Global Constraints

- Project hard rules (`CLAUDE.md`): no raw Kafka/AMQP/Redis client outside `libs/messaging`; domain imports no infra; every message carries `correlationId` + `causationId` + `eventId` (AMQP headers via `packEnvelope`); Kafka only source of truth; no hosted deps; no observability stack.
- Event evolution: proto fields append-only, only optional additions. New field numbers: `HoldSeats.ttl_seconds = 6`, `SeatsHeld.expires_at_ms = 5`, `SeatSnapshot.expires_at_ms = 6`, `RejectionReason` values `HOLD_NOT_FOUND = 4`, `NOT_YET_EXPIRED = 5`. `buf lint` must pass; breaking-change check must pass.
- `apply` is total and never throws. Aggregates have no clock: time arrives as command fields (`requestedAtMs`, `nowMs`).
- `ExpireHold` is NOT put through the writer's idempotency cache (deviation from spec §1, justified: `decide` is already idempotent — a duplicate yields `HoldExpireRejected(HOLD_NOT_FOUND)`; the cache's key extraction is `HoldSeats`-only). Update the spec in Task 9.
- Queue/exchange names via `topology(prefix)`; tests pass a `TEST_RUN_ID`-derived prefix, production uses `''`. Names: exchanges `seatlock.work` (topic), `seatlock.delayed` (`x-delayed-message`, `x-delayed-type: topic`), `seatlock.dlx` (topic); queues `q.hold.expire` (key `hold.expire`), `q.notify.email` (key `notify.email`); DLQs `q.dlq.<queue name without q. prefix>` bound on `seatlock.dlx` with key `dlq.<same>`. Retry delays `[1000, 5000, 30000]` ms, header `x-retry-count`; prefetch default 10.
- Ports: workflow health 3003, seat-writer 3004. Host ports non-standard: Kafka 19092, Redis 16379, Postgres 15432; RabbitMQ 5672/15672 (`seatlock`/`seatlock`).
- Test rules (`.claude/rules/testing.md`): never `sleep` to wait for async effects (poll a condition with timeout); spawned services strip `NX_*` env, spawn `node_modules/.bin/nx run <project>:serve` directly with `detached: true`, kill via negative pid; assert state, not logs. Run `./x check` before every commit. Conventional commits scoped by Nx project; branch `phase/4-work-queues`.
- Search protocol: `./x find` / `rg`, never leading `grep`/`find`.

**User decisions (already made):**
- Scope A: full vertical slice (expiry + notifications), `log` notification driver only, no driver interface.
- Delayed exchange via a Dockerfile on the pinned base image that installs the pinned delayed-message plugin (not TTL+DLX chaining).
- Design approved; spec approved 2026-11-18.

**Plan decisions resolving the spec's open item (flag at handoff):** timer delay = `max(0, expiresAtMs - now) + 1000ms` margin; a `NOT_YET_EXPIRED` rejection is NOT re-armed (ceiling: a hold whose timer fires early by >1s stays held until something else frees it — acceptable in dev, same host clock).

## Review Focus

1. Hold with `ttlSeconds` absent/0 → never expires (old replayed commands, `expiresAtMs` undefined); aggregate must not throw and workflow must not arm a timer. (Task 1, Task 7 tests)
2. `ExpireHold` for a hold whose seats were re-held under a *different* `holdId` after an earlier expiry → must reject `HOLD_NOT_FOUND`, never free the new holder's seats. (Task 1 test)
3. Duplicate `SeatsHeld` redelivery from Kafka (at-least-once) → duplicate timers → duplicate `ExpireHold`; second must be a harmless rejection. (Task 1 + Task 8)
4. Workflow group reset/replay re-sends notifications (side effects are not idempotent). Accepted at-least-once; documented in `apps/workflow/CLAUDE.md` (Task 7). Do not run `./x replay` on the workflow group.
5. Poison message (undecodable protobuf) on a work queue → must retry then land in DLQ, never wedge the consumer or hot-loop. (Task 6 test)

---

### Task 0: Contracts — proto changes and regen

**Goal:** Add the wire types for TTL, expiry command/events, new rejection reasons, snapshot `expires_at_ms`, and the two work-queue task messages; regenerate `libs/contracts`.

**Files:**
- Modify: `proto/seatlock/v1/commands.proto`, `proto/seatlock/v1/events.proto`, `proto/seatlock/v1/snapshots.proto`
- Create: `proto/seatlock/v1/work.proto`
- Regenerate: `libs/contracts/src/gen/**` (via `tools/proto/regen.sh`)

**Acceptance Criteria:**
- [ ] `HoldSeats.ttl_seconds`, `SeatsHeld.expires_at_ms`, `SeatSnapshot.expires_at_ms` exist with the field numbers in Global Constraints
- [ ] `ExpireHold`, `HoldExpired`, `HoldExpireRejected`, `HoldExpiryTimer`, `NotifyEmail` messages exist; `RejectionReason` has values 4 and 5
- [ ] `tools/proto/regen.sh` exits 0 and generated TS exports `ExpireHoldSchema`, `HoldExpiredSchema`, `HoldExpireRejectedSchema`, `HoldExpiryTimerSchema`, `NotifyEmailSchema`
- [ ] `buf breaking --against '.git#branch=main,subdir=proto'` (from `proto/`) exits 0

**Verify:** `tools/proto/regen.sh && (cd proto && ../node_modules/.bin/buf breaking --against '.git#branch=main,subdir=proto') && rg -n "ExpireHoldSchema|NotifyEmailSchema" libs/contracts/src` → regen succeeds, breaking exits 0, both symbols found

**Steps:**

- [ ] **Step 1: Branch**

```bash
git switch -c phase/4-work-queues
```

- [ ] **Step 2: Edit `commands.proto`** — append field to `HoldSeats` and add `ExpireHold`

```proto
// (inside message HoldSeats, after requested_at_ms = 5)
  int32 ttl_seconds = 6;       // 0/absent = hold never expires; otherwise expires_at = requested_at_ms + ttl

// Ask to free a hold whose TTL has elapsed. Sent by the workflow service when a delayed timer
// fires. seat_writer answers with HoldExpired or HoldExpireRejected; duplicates are harmless.
message ExpireHold {
  string performance_id = 1;
  string hold_id = 2;
  int64 now_ms = 3;            // workflow's clock at fire time — the aggregate has no clock
}
```

- [ ] **Step 3: Edit `events.proto`** — field on `SeatsHeld`, enum values, two messages

```proto
// (inside message SeatsHeld, after held_at_ms = 4)
  int64 expires_at_ms = 5;     // 0/absent = never expires

// (inside enum RejectionReason, after PERFORMANCE_ALREADY_SEEDED = 3)
  REJECTION_REASON_HOLD_NOT_FOUND = 4;
  REJECTION_REASON_NOT_YET_EXPIRED = 5;

// A hold's TTL elapsed and its seats are available again.
message HoldExpired {
  string performance_id = 1;
  repeated string seat_ids = 2;
  string hold_id = 3;
}

// ExpireHold was refused: unknown/already-released hold, or its TTL has not elapsed yet.
// Operational noise, not shown to buyers.
message HoldExpireRejected {
  string performance_id = 1;
  string hold_id = 2;
  RejectionReason reason = 3;
}
```

- [ ] **Step 4: Edit `snapshots.proto`** — in `SeatSnapshot` after `hold_id = 5`:

```proto
  int64 expires_at_ms = 6;    // 0 when no expiry / not held
```

- [ ] **Step 5: Create `proto/seatlock/v1/work.proto`**

```proto
syntax = "proto3";

package seatlock.v1;

// Task messages carried on RabbitMQ (seatlock.work / seatlock.delayed), wrapped in the same
// Envelope as Kafka messages. See .claude/rules/messaging.md#rabbitmq-topology.

// Delayed timer armed by workflow for each SeatsHeld with an expiry. When it fires, workflow
// produces ExpireHold. Routing key: hold.expire.
message HoldExpiryTimer {
  string performance_id = 1;
  string hold_id = 2;
  int64 expires_at_ms = 3;
}

// A notification task. kind is "HOLD_PLACED" | "HOLD_EXPIRED". Routing key: notify.email.
message NotifyEmail {
  string kind = 1;
  string performance_id = 2;
  string hold_id = 3;
  repeated string seat_ids = 4;
}
```

- [ ] **Step 6: Regenerate and check**

Run: `tools/proto/regen.sh`
Expected: `buf lint` clean, `generated -> libs/contracts/src/gen`.
Run: `cd proto && ../node_modules/.bin/buf breaking --against '.git#branch=main,subdir=proto'`
Expected: exit 0 (if `main` lacks `proto/` layout, use `--against '.git#branch=HEAD,subdir=proto'` before your edits are committed and report which was used).

- [ ] **Step 7: Commit**

```bash
git add proto libs/contracts
git commit -m "feat(contracts): add hold TTL, ExpireHold/HoldExpired and work-queue task messages"
```

---

### Task 1: Domain — TTL and ExpireHold in the seat-map aggregate

**Goal:** Pure `decide`/`apply` support for hold TTL, `ExpireHold`, `HoldExpired`, `HoldExpireRejected`, with specs for every path.

**Files:**
- Modify: `libs/domain/src/lib/seat-map/types.ts`, `libs/domain/src/lib/seat-map/seat-map.aggregate.ts`
- Test: `libs/domain/src/lib/seat-map/seat-map.aggregate.spec.ts`

**Acceptance Criteria:**
- [ ] `HoldSeats` with `ttlSeconds: 30` and `requestedAtMs: 1000` emits `SeatsHeld.expiresAtMs === 31000`; absent/0 TTL leaves `expiresAtMs` undefined
- [ ] `ExpireHold` frees all seats of the hold iff `nowMs >= expiresAtMs`, emitting `HoldExpired` with bare `seatIds`
- [ ] Rejections: `HOLD_NOT_FOUND` (no matching held seats, incl. a re-hold under another holdId), `NOT_YET_EXPIRED` (nowMs < expiresAtMs, or hold has no expiry)
- [ ] `apply(HoldExpired)` returns seats `AVAILABLE` with no `holdId`/`expiresAtMs`; does not touch other holds' seats; never throws on unknown seats
- [ ] Duplicate `ExpireHold` after expiry → `HoldExpireRejected(HOLD_NOT_FOUND)`

**Verify:** `pnpm nx test @seatlock/domain` → all specs pass

**Steps:**

- [ ] **Step 1: Write failing specs** — append to `seat-map.aggregate.spec.ts` (reuse the file's existing helpers for seeding; if none, build state with `specFor(seatMapMachine).given([...])` as the file already does):

```ts
describe('hold expiry', () => {
  const seeded = { type: 'PerformanceSeeded', performanceId: 'p1', seats: [
    { seatId: 'A-1', section: 's', priceTierId: 't' },
    { seatId: 'A-2', section: 's', priceTierId: 't' },
  ] } as const;
  const held = (holdId: string, expiresAtMs?: number) => ({
    type: 'SeatsHeld', performanceId: 'p1', seatIds: ['A-1', 'A-2'], holdId, heldAtMs: 1000,
    ...(expiresAtMs === undefined ? {} : { expiresAtMs }),
  }) as const;
  const expire = (holdId: string, nowMs: number) =>
    ({ type: 'ExpireHold', performanceId: 'p1', holdId, nowMs }) as const;

  it('HoldSeats with ttl sets expiresAtMs', () => {
    const events = specFor(seatMapMachine).given([seeded]).when({
      type: 'HoldSeats', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h1', requestedAtMs: 1000, ttlSeconds: 30,
    });
    expect(events).toEqual([{ type: 'SeatsHeld', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h1', heldAtMs: 1000, expiresAtMs: 31000 }]);
  });

  it('HoldSeats without ttl has no expiresAtMs', () => {
    const [e] = specFor(seatMapMachine).given([seeded]).when({
      type: 'HoldSeats', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h1', requestedAtMs: 1000,
    });
    expect(e).toEqual({ type: 'SeatsHeld', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h1', heldAtMs: 1000 });
  });

  it('ExpireHold at/after expiry frees the seats', () => {
    const events = specFor(seatMapMachine).given([seeded, held('h1', 5000)]).when(expire('h1', 5000));
    expect(events).toEqual([{ type: 'HoldExpired', performanceId: 'p1', seatIds: ['A-1', 'A-2'], holdId: 'h1' }]);
  });

  it('ExpireHold before expiry is rejected NOT_YET_EXPIRED', () => {
    const events = specFor(seatMapMachine).given([seeded, held('h1', 5000)]).when(expire('h1', 4999));
    expect(events).toEqual([{ type: 'HoldExpireRejected', performanceId: 'p1', holdId: 'h1', reason: 'NOT_YET_EXPIRED' }]);
  });

  it('ExpireHold on a hold with no expiry is rejected NOT_YET_EXPIRED', () => {
    const events = specFor(seatMapMachine).given([seeded, held('h1')]).when(expire('h1', 999999));
    expect(events).toEqual([{ type: 'HoldExpireRejected', performanceId: 'p1', holdId: 'h1', reason: 'NOT_YET_EXPIRED' }]);
  });

  it('ExpireHold for unknown hold is rejected HOLD_NOT_FOUND', () => {
    const events = specFor(seatMapMachine).given([seeded]).when(expire('nope', 1));
    expect(events).toEqual([{ type: 'HoldExpireRejected', performanceId: 'p1', holdId: 'nope', reason: 'HOLD_NOT_FOUND' }]);
  });

  it('duplicate ExpireHold after expiry is HOLD_NOT_FOUND', () => {
    const events = specFor(seatMapMachine)
      .given([seeded, held('h1', 5000), { type: 'HoldExpired', performanceId: 'p1', seatIds: ['A-1', 'A-2'], holdId: 'h1' }])
      .when(expire('h1', 6000));
    expect(events).toEqual([{ type: 'HoldExpireRejected', performanceId: 'p1', holdId: 'h1', reason: 'HOLD_NOT_FOUND' }]);
  });

  it('stale ExpireHold never frees a later holder', () => {
    const events = specFor(seatMapMachine)
      .given([seeded, held('h1', 5000),
        { type: 'HoldExpired', performanceId: 'p1', seatIds: ['A-1', 'A-2'], holdId: 'h1' },
        held('h2', 99999)])
      .when(expire('h1', 6000));
    expect(events).toEqual([{ type: 'HoldExpireRejected', performanceId: 'p1', holdId: 'h1', reason: 'HOLD_NOT_FOUND' }]);
  });

  it('after expiry the seat can be held again', () => {
    const events = specFor(seatMapMachine)
      .given([seeded, held('h1', 5000), { type: 'HoldExpired', performanceId: 'p1', seatIds: ['A-1', 'A-2'], holdId: 'h1' }])
      .when({ type: 'HoldSeats', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h2', requestedAtMs: 7000 });
    expect(events[0]?.type).toBe('SeatsHeld');
  });
});
```

- [ ] **Step 2: Run to verify failure**

Run: `pnpm nx test @seatlock/domain`
Expected: FAIL (type errors / unknown command types).

- [ ] **Step 3: Implement types** — in `types.ts`:

```ts
export interface SeatState {
  readonly status: SeatStatus;
  readonly section: string;
  readonly priceTierId: string;
  readonly holdId?: string;
  readonly expiresAtMs?: number;
}

export type RejectionReason =
  | 'SEAT_NOT_AVAILABLE'
  | 'SEAT_UNKNOWN'
  | 'PERFORMANCE_ALREADY_SEEDED'
  | 'HOLD_NOT_FOUND'
  | 'NOT_YET_EXPIRED';

export interface HoldSeatsCommand {
  readonly type: 'HoldSeats';
  readonly performanceId: string;
  readonly seatIds: readonly string[];
  readonly holdId: string;
  readonly requestedAtMs: number;
  readonly ttlSeconds?: number;
}

export interface ExpireHoldCommand {
  readonly type: 'ExpireHold';
  readonly performanceId: string;
  readonly holdId: string;
  readonly nowMs: number;
}

export type Command = SeedPerformanceCommand | HoldSeatsCommand | ExpireHoldCommand;

export interface SeatsHeldEvent {
  readonly type: 'SeatsHeld';
  readonly performanceId: string;
  readonly seatIds: readonly string[];
  readonly holdId: string;
  readonly heldAtMs: number;
  readonly expiresAtMs?: number;
}

export interface HoldExpiredEvent {
  readonly type: 'HoldExpired';
  readonly performanceId: string;
  readonly seatIds: readonly string[];
  readonly holdId: string;
}

export interface HoldExpireRejectedEvent {
  readonly type: 'HoldExpireRejected';
  readonly performanceId: string;
  readonly holdId: string;
  readonly reason: RejectionReason;
}

export type DomainEvent =
  | PerformanceSeededEvent
  | PerformanceSeedRejectedEvent
  | SeatsHeldEvent
  | SeatsHeldRejectedEvent
  | HoldExpiredEvent
  | HoldExpireRejectedEvent;
```

(Replace the existing `SeatState`, `RejectionReason`, `HoldSeatsCommand`, `Command`, `SeatsHeldEvent`, `DomainEvent` definitions; keep the rest.)

- [ ] **Step 4: Implement aggregate** — in `seat-map.aggregate.ts`.

In `decide`, replace the `SeatsHeld` return in `HoldSeats` with:

```ts
      const ttl = command.ttlSeconds ?? 0;
      return [
        {
          type: 'SeatsHeld',
          performanceId: command.performanceId,
          seatIds: command.seatIds,
          holdId: command.holdId,
          heldAtMs: command.requestedAtMs,
          ...(ttl > 0 ? { expiresAtMs: command.requestedAtMs + ttl * 1000 } : {}),
        },
      ];
```

Add a new case:

```ts
    case 'ExpireHold': {
      // ponytail: O(seats in partition) scan per expiry; index holdId -> keys if profiling shows it matters.
      const prefix = `${command.performanceId}::`;
      const held = Object.entries(state).filter(
        ([key, seat]) => key.startsWith(prefix) && seat.status === 'HELD' && seat.holdId === command.holdId,
      );
      if (held.length === 0) return [rejectExpire(command, 'HOLD_NOT_FOUND')];
      const expired = held.every(
        ([, seat]) => seat.expiresAtMs !== undefined && command.nowMs >= seat.expiresAtMs,
      );
      if (!expired) return [rejectExpire(command, 'NOT_YET_EXPIRED')];
      return [
        {
          type: 'HoldExpired',
          performanceId: command.performanceId,
          seatIds: held.map(([key]) => key.slice(prefix.length)),
          holdId: command.holdId,
        },
      ];
    }
```

In `apply`, change `SeatsHeld` to record expiry and add `HoldExpired`:

```ts
        next[key] = {
          ...seat,
          status: 'HELD',
          holdId: event.holdId,
          ...(event.expiresAtMs !== undefined ? { expiresAtMs: event.expiresAtMs } : {}),
        };
```

```ts
    case 'HoldExpired': {
      const next: Record<string, SeatState> = { ...state };
      for (const seatId of event.seatIds) {
        const key = seatKey(event.performanceId, seatId);
        const seat = next[key];
        if (!seat || seat.holdId !== event.holdId) continue; // defensive: never free someone else's hold
        const { holdId: _h, expiresAtMs: _e, ...rest } = seat;
        next[key] = { ...rest, status: 'AVAILABLE' };
      }
      return next;
    }
```

Add `case 'HoldExpireRejected':` next to the other rejection no-op cases, and the helper:

```ts
function rejectExpire(
  command: Extract<Command, { type: 'ExpireHold' }>,
  reason: 'HOLD_NOT_FOUND' | 'NOT_YET_EXPIRED',
): DomainEvent {
  return { type: 'HoldExpireRejected', performanceId: command.performanceId, holdId: command.holdId, reason };
}
```

If eslint flags `_h`/`_e` unused, destructure via a small `omit` instead; do not disable the rule file-wide.

- [ ] **Step 5: Run to verify pass**

Run: `pnpm nx test @seatlock/domain && pnpm nx lint @seatlock/domain`
Expected: PASS, lint clean.

- [ ] **Step 6: Commit**

```bash
git add libs/domain
git commit -m "feat(domain): hold TTL and ExpireHold in the seat-map aggregate"
```

---

### Task 2: Codec — wire ↔ domain for the new types

**Goal:** `libs/seat-map-codec` encodes/decodes TTL, `ExpireHold`, `HoldExpired`, `HoldExpireRejected`, the new reasons, snapshot `expiresAtMs`, plus a Redis `releaseFields` helper.

**Files:**
- Modify: `libs/seat-map-codec/src/lib/commands.ts`, `events.ts`, `reason.ts`, `snapshots.ts`, `redis-projection.ts`
- Test: `libs/seat-map-codec/src/lib/codec.spec.ts`, `snapshots.spec.ts`, `redis-projection.spec.ts`

**Acceptance Criteria:**
- [ ] Round-trip encode→decode equality for `HoldSeats{ttlSeconds}`, `ExpireHold`, `SeatsHeld{expiresAtMs}`, `HoldExpired`, `HoldExpireRejected` (both new reasons)
- [ ] Absent TTL/expiry round-trips to *absent* (not `0`) on the domain side
- [ ] Snapshot with a held seat carrying `expiresAtMs` round-trips; seat without it round-trips without the key
- [ ] `releaseFields(['A-1'])` → `['A-1.status','AVAILABLE','A-1.holdId','']`; `parseSeatMapHash` of the result gives `AVAILABLE`/`null`

**Verify:** `pnpm nx test @seatlock/seat-map-codec` → all pass

**Steps:**

- [ ] **Step 1: Failing tests** — add to `codec.spec.ts` (use the file's existing meta/helper style):

```ts
const meta = { correlationId: 'c', causationId: 'c' };

it('round-trips HoldSeats with ttl and ExpireHold', () => {
  const hold = { type: 'HoldSeats', performanceId: 'p', seatIds: ['A-1'], holdId: 'h', requestedAtMs: 5, ttlSeconds: 30 } as const;
  expect(decodeCommand(unpackEnvelope(encodeCommand(hold, meta).bytes))).toEqual(hold);
  const noTtl = { type: 'HoldSeats', performanceId: 'p', seatIds: ['A-1'], holdId: 'h', requestedAtMs: 5 } as const;
  expect(decodeCommand(unpackEnvelope(encodeCommand(noTtl, meta).bytes))).toEqual(noTtl);
  const exp = { type: 'ExpireHold', performanceId: 'p', holdId: 'h', nowMs: 99 } as const;
  expect(decodeCommand(unpackEnvelope(encodeCommand(exp, meta).bytes))).toEqual(exp);
});

it('round-trips expiry events', () => {
  const events = [
    { type: 'SeatsHeld', performanceId: 'p', seatIds: ['A-1'], holdId: 'h', heldAtMs: 1, expiresAtMs: 31 },
    { type: 'SeatsHeld', performanceId: 'p', seatIds: ['A-1'], holdId: 'h', heldAtMs: 1 },
    { type: 'HoldExpired', performanceId: 'p', seatIds: ['A-1'], holdId: 'h' },
    { type: 'HoldExpireRejected', performanceId: 'p', holdId: 'h', reason: 'HOLD_NOT_FOUND' },
    { type: 'HoldExpireRejected', performanceId: 'p', holdId: 'h', reason: 'NOT_YET_EXPIRED' },
  ] as const;
  for (const e of events) expect(decodeEvent(unpackEnvelope(encodeEvent(e, meta).bytes))).toEqual(e);
});
```

(ensure `unpackEnvelope` is imported from `@seatlock/messaging`; add if the spec doesn't already import it.) Add to `snapshots.spec.ts` a round-trip case with `{ A-1: { status:'HELD', section:'s', priceTierId:'t', holdId:'h', expiresAtMs: 123 } }` and one without `expiresAtMs`. Add to `redis-projection.spec.ts`:

```ts
it('releaseFields frees a seat', () => {
  const fields = releaseFields(['A-1']);
  expect(fields).toEqual(['A-1.status', 'AVAILABLE', 'A-1.holdId', '']);
  const seat = parseSeatMapHash({ 'A-1.status': 'AVAILABLE', 'A-1.holdId': '' })['A-1'];
  expect(seat?.status).toBe('AVAILABLE');
  expect(seat?.holdId).toBeNull();
});
```

- [ ] **Step 2: Run to verify failure** — `pnpm nx test @seatlock/seat-map-codec` → FAIL.

- [ ] **Step 3: Implement.**

`reason.ts` — add both maps' entries:

```ts
  HOLD_NOT_FOUND: WireReason.HOLD_NOT_FOUND,
  NOT_YET_EXPIRED: WireReason.NOT_YET_EXPIRED,
```
```ts
  [WireReason.HOLD_NOT_FOUND]: 'HOLD_NOT_FOUND',
  [WireReason.NOT_YET_EXPIRED]: 'NOT_YET_EXPIRED',
```

`commands.ts` — import `ExpireHoldSchema`; in `encodeCommand` `HoldSeats` add `ttlSeconds: command.ttlSeconds ?? 0,`; add:

```ts
    case 'ExpireHold':
      return packEnvelope(
        ExpireHoldSchema,
        create(ExpireHoldSchema, {
          performanceId: command.performanceId,
          holdId: command.holdId,
          nowMs: BigInt(command.nowMs),
        }),
        meta,
      );
```

In `decodeCommand` `HoldSeats` return add `...(msg.ttlSeconds > 0 ? { ttlSeconds: msg.ttlSeconds } : {}),` and add:

```ts
    case ExpireHoldSchema.typeName: {
      const msg = unpackPayload(envelope, ExpireHoldSchema);
      return { type: 'ExpireHold', performanceId: msg.performanceId, holdId: msg.holdId, nowMs: Number(msg.nowMs) };
    }
```

`events.ts` — import `HoldExpiredSchema`, `HoldExpireRejectedSchema`. `SeatsHeld` encode: add `expiresAtMs: BigInt(event.expiresAtMs ?? 0),`; decode: add `...(msg.expiresAtMs > 0n ? { expiresAtMs: Number(msg.expiresAtMs) } : {}),`. New encode cases:

```ts
    case 'HoldExpired':
      return packEnvelope(
        HoldExpiredSchema,
        create(HoldExpiredSchema, { performanceId: event.performanceId, seatIds: [...event.seatIds], holdId: event.holdId }),
        meta,
      );
    case 'HoldExpireRejected':
      return packEnvelope(
        HoldExpireRejectedSchema,
        create(HoldExpireRejectedSchema, {
          performanceId: event.performanceId,
          holdId: event.holdId,
          reason: reasonToWire(event.reason),
        }),
        meta,
      );
```

New decode cases:

```ts
    case HoldExpiredSchema.typeName: {
      const msg = unpackPayload(envelope, HoldExpiredSchema);
      return { type: 'HoldExpired', performanceId: msg.performanceId, seatIds: msg.seatIds, holdId: msg.holdId };
    }
    case HoldExpireRejectedSchema.typeName: {
      const msg = unpackPayload(envelope, HoldExpireRejectedSchema);
      const reason = reasonFromWire(msg.reason);
      if (!reason) return undefined;
      return { type: 'HoldExpireRejected', performanceId: msg.performanceId, holdId: msg.holdId, reason };
    }
```

`snapshots.ts` — encode seat: add `expiresAtMs: BigInt(s.expiresAtMs ?? 0),`; decode: add `...(s.expiresAtMs > 0n ? { expiresAtMs: Number(s.expiresAtMs) } : {}),`.

`redis-projection.ts` — add:

```ts
export function releaseFields(seatIds: readonly string[]): string[] {
  const fields: string[] = [];
  for (const seatId of seatIds) {
    fields.push(`${seatId}.status`, 'AVAILABLE', `${seatId}.holdId`, '');
  }
  return fields;
}
```

- [ ] **Step 4: Run to verify pass** — `pnpm nx run-many -t test,lint,typecheck --projects=@seatlock/seat-map-codec,@seatlock/domain` → PASS. (Typecheck of dependents is finished in Task 3.)

- [ ] **Step 5: Commit**

```bash
git add libs/seat-map-codec
git commit -m "feat(seat-map-codec): encode/decode hold expiry commands, events and snapshot expiry"
```

---

### Task 3: Projections and realtime — handle HoldExpired

**Goal:** Postgres, Redis and realtime-gateway turn a `HoldExpired` into seats AVAILABLE; exhaustive switches compile.

**Files:**
- Modify: `libs/persistence/src/lib/seat-projection.repository.ts`, `apps/projector/src/app/postgres-projection.ts`, `apps/projector/src/app/redis-projection.ts`, `apps/realtime-gateway/src/app/realtime-projection.controller.ts`
- Test: `libs/persistence/src/lib/seat-projection.repository.spec.ts` only if a spec file already exists there; otherwise covered by Task 8 + Task 10

**Acceptance Criteria:**
- [ ] `repo.markAvailable(performanceId, seatIds)` sets `status='AVAILABLE'`, `holdId=null`, returns affected count
- [ ] Redis handler `hset`s `releaseFields(event.seatIds)` on `HoldExpired`; `HoldExpireRejected` is a no-op
- [ ] Realtime gateway pushes `{seatId, status:'AVAILABLE', holdId:null}` per freed seat
- [ ] `pnpm nx run-many -t typecheck,lint --projects=@seatlock/projector,@seatlock/realtime-gateway,@seatlock/persistence,@seatlock/seat-writer,@seatlock/api-gateway` passes (exhaustive switches)

**Verify:** `pnpm nx run-many -t typecheck,lint --projects=@seatlock/projector,@seatlock/realtime-gateway,@seatlock/persistence,@seatlock/seat-writer,@seatlock/api-gateway` → success

**Steps:**

- [ ] **Step 1: Run typecheck to see the break** — `pnpm nx run-many -t typecheck --projects=@seatlock/projector,@seatlock/realtime-gateway` → FAIL on non-exhaustive switches (expected after Task 1).

- [ ] **Step 2: Repository** — add inside the returned object in `seat-projection.repository.ts`:

```ts
    /** Inverse of markHeld, for HoldExpired. Partial UPDATE, idempotent (running it twice is a no-op). */
    async markAvailable(performanceId: string, seatIds: readonly string[]): Promise<number> {
      if (seatIds.length === 0) return 0;
      const result = await repo.update(
        { performanceId, seatId: In([...seatIds]) },
        { status: 'AVAILABLE', holdId: null },
      );
      return result.affected ?? 0;
    },
```

- [ ] **Step 3: Postgres handler** — in the `switch (event.type)` add before the rejection case:

```ts
        case 'HoldExpired': {
          const affected = await repo.markAvailable(event.performanceId, event.seatIds);
          if (affected !== event.seatIds.length) {
            log.error(
              { performanceId: event.performanceId, seatIds: event.seatIds, affected },
              'markAvailable affected fewer rows than expected -- projection is missing a seed row',
            );
          }
          break;
        }
```
and add `case 'HoldExpireRejected':` to the no-op rejection group.

- [ ] **Step 4: Redis handler** — import `releaseFields` from `@seatlock/seat-map-codec`; add:

```ts
        case 'HoldExpired':
          await redis.hset(seatMapRedisKey(event.performanceId), releaseFields(event.seatIds));
          break;
```
and `case 'HoldExpireRejected':` to the no-op group.

- [ ] **Step 5: Realtime** — in `realtime-projection.controller.ts` add:

```ts
          case 'HoldExpired':
            this.gateway.pushDelta(
              event.performanceId,
              event.seatIds.map((seatId) => ({ seatId, status: 'AVAILABLE' as const, holdId: null })),
            );
            break;
```
and `case 'HoldExpireRejected':` to the no-op group. Check `pushDelta`'s parameter type accepts a delta without `section`/`priceTierId` (the `SeatsHeld` branch already does).

- [ ] **Step 6: Verify** — run the Verify command. Expected: success. Fix any other exhaustive switch the compiler reports (`./x find "case 'SeatsHeldRejected'"`).

- [ ] **Step 7: Commit**

```bash
git add libs/persistence apps/projector apps/realtime-gateway
git commit -m "feat(projector): project HoldExpired to Postgres, Redis and realtime fan-out"
```

---

### Task 4: api-gateway — default hold TTL

**Goal:** Holds created via REST carry a TTL from `HOLD_TTL_SECONDS` (default 300).

**Files:**
- Modify: `apps/api-gateway/src/app/seats.controller.ts`
- Create or modify: `.env.example` (check `rg --files --hidden -g '.env*' -g '!node_modules'` first; infra.md says it must exist — if absent, create it containing only variables actually used today: `KAFKA_BROKERS=localhost:19092`, `POSTGRES_URL=`(read `libs/persistence` for the real default), `REDIS_URL=redis://localhost:16379`, `RABBITMQ_URL=amqp://seatlock:seatlock@localhost:5672`, `HOLD_TTL_SECONDS=300`, `NOTIFICATION_DRIVER=log`)

**Acceptance Criteria:**
- [ ] `POST /performances/:id/holds` produces a `HoldSeats` command with `ttlSeconds = HOLD_TTL_SECONDS ?? 300`
- [ ] Non-numeric or non-positive `HOLD_TTL_SECONDS` fails fast at startup with a clear error (no silent "never expires")
- [ ] `.env.example` lists `HOLD_TTL_SECONDS`, `RABBITMQ_URL`, `NOTIFICATION_DRIVER`

**Verify:** `pnpm nx run-many -t typecheck,lint --projects=@seatlock/api-gateway` → success; `rg -n "HOLD_TTL_SECONDS" apps/api-gateway .env.example` → both hit

**Steps:**

- [ ] **Step 1: Implement** — at top of `seats.controller.ts`:

```ts
function readHoldTtlSeconds(): number {
  const raw = process.env['HOLD_TTL_SECONDS'] ?? '300';
  const ttl = Number(raw);
  if (!Number.isInteger(ttl) || ttl <= 0) {
    throw new Error(`HOLD_TTL_SECONDS must be a positive integer, got "${raw}"`);
  }
  return ttl;
}

const HOLD_TTL_SECONDS = readHoldTtlSeconds();
```
and in the `HoldSeats` command literal add `ttlSeconds: HOLD_TTL_SECONDS,`.

- [ ] **Step 2: Env file** — add the three variables (see Files).

- [ ] **Step 3: Verify and commit**

```bash
pnpm nx run-many -t typecheck,lint --projects=@seatlock/api-gateway
git add apps/api-gateway .env.example
git commit -m "feat(api-gateway): attach HOLD_TTL_SECONDS to hold commands"
```

---

### Task 5: RabbitMQ image with the delayed-message plugin

**Goal:** The `rabbitmq` Compose service runs a pinned base image with the pinned delayed-message plugin enabled.

**Files:**
- Create: `tools/compose/rabbitmq/Dockerfile`
- Modify: `docker-compose.yml` (rabbitmq service), `.claude/rules/infra.md` (image table)

**Acceptance Criteria:**
- [ ] Base image is an exact version tag (not `4`/`latest`); plugin release matches the broker's minor version; download is checksum-verified
- [ ] `docker compose --profile queues up -d --build rabbitmq` becomes healthy
- [ ] `rabbitmq-plugins list -e` inside the container shows `rabbitmq_delayed_message_exchange`
- [ ] `infra.md` records the exact base tag and plugin version

**Verify:** `docker compose --profile queues up -d --build rabbitmq && docker compose exec rabbitmq rabbitmq-plugins list -e | rg delayed` → one line containing `rabbitmq_delayed_message_exchange`

**Steps:**

- [ ] **Step 1: Resolve versions** — find what `4-management-alpine` currently is, and the matching plugin release:

```bash
docker run --rm rabbitmq:4-management-alpine rabbitmqctl version
gh release list -R rabbitmq/rabbitmq-delayed-message-exchange -L 10
```
Pick the plugin release whose version line matches the broker's major.minor (the plugin's release notes state supported RabbitMQ versions). Pin the base to the exact `rabbitmq:<X.Y.Z>-management-alpine` the first command reported. Download the `.ez` once and compute `sha256sum` — record both in the Dockerfile.

- [ ] **Step 2: Create `tools/compose/rabbitmq/Dockerfile`** (substitute the values from Step 1; do not commit with angle brackets):

```dockerfile
FROM rabbitmq:<X.Y.Z>-management-alpine
ADD --checksum=sha256:<sha256-of-ez> \
  https://github.com/rabbitmq/rabbitmq-delayed-message-exchange/releases/download/v<P.Q.R>/rabbitmq_delayed_message_exchange-<P.Q.R>.ez \
  /plugins/
RUN chown rabbitmq:rabbitmq /plugins/rabbitmq_delayed_message_exchange-*.ez \
 && rabbitmq-plugins enable --offline rabbitmq_delayed_message_exchange
```

- [ ] **Step 3: Compose** — in `docker-compose.yml` replace `image: rabbitmq:4-management-alpine` with:

```yaml
    build:
      context: tools/compose/rabbitmq
    image: seatlock/rabbitmq:<X.Y.Z>-delayed
```

- [ ] **Step 4: Docs** — update the RabbitMQ row of `.claude/rules/infra.md`: image `seatlock/rabbitmq:<X.Y.Z>-delayed` built from `tools/compose/rabbitmq/Dockerfile` on `rabbitmq:<X.Y.Z>-management-alpine` + delayed-message plugin `<P.Q.R>`.

- [ ] **Step 5: Verify** — run the Verify command. Expected: plugin line printed, container healthy (`docker compose ps rabbitmq`).

- [ ] **Step 6: Commit**

```bash
git add tools/compose docker-compose.yml .claude/rules/infra.md
git commit -m "feat(infra): rabbitmq image with pinned delayed-message plugin"
```

---

### Task 6: `WorkQueue` primitive in libs/messaging

**Goal:** One class owning all amqplib usage: topology declaration, publish (optionally delayed), consume with delayed-exchange retry backoff and DLX → DLQ, plus DLQ peek/requeue helpers.

**Files:**
- Create: `libs/messaging/src/lib/work-queue.ts`
- Modify: `libs/messaging/src/index.ts`, `libs/messaging/package.json` (deps), `pnpm-lock.yaml`
- Test: `libs/messaging/src/lib/work-queue.integration.spec.ts`

**Acceptance Criteria:**
- [ ] `pnpm add amqplib` and `-D @types/amqplib` pinned to exact installed versions in `libs/messaging`
- [ ] `topology(prefix)` returns names per Global Constraints; `connect()` is idempotent (re-declaring identical topology doesn't error)
- [ ] A message published with `delayMs: 500` is delivered no earlier than ~500ms and exactly once
- [ ] A handler that throws N=`retryDelaysMs.length` times is redelivered each time with `x-retry-count` 1..N; after the final failure the message sits in the DLQ with `x-retry-count == N` and an `x-death` header; the consumer keeps processing later messages
- [ ] An undecodable payload (random bytes) goes through retry then DLQ without wedging the consumer
- [ ] `peekDlq` returns DLQ messages without removing them; `requeueDlq` moves them back to the work exchange and empties the DLQ
- [ ] No `amqplib` import exists outside `libs/messaging` (`rg -n "from 'amqplib'" apps libs --glob '!libs/messaging/**'` → no hits)

**Verify:** `docker compose --profile queues up -d rabbitmq && pnpm nx test @seatlock/messaging` → work-queue integration spec passes

**Steps:**

- [ ] **Step 1: Dependencies**

```bash
pnpm --filter @seatlock/messaging add amqplib
pnpm --filter @seatlock/messaging add -D @types/amqplib
```
Edit `libs/messaging/package.json` so both versions are exact (no `^`). Same treatment as other pins in this repo for packages that drift.

- [ ] **Step 2: Write the failing integration spec** — `libs/messaging/src/lib/work-queue.integration.spec.ts`. Every test builds its own prefix from `TEST_RUN_ID` + a random suffix, and uses `retryDelaysMs: [50, 50, 50]`.

```ts
import { randomUUID } from 'node:crypto';
import { afterEach, describe, expect, it } from 'vitest';
import { create } from '@bufbuild/protobuf';
import { NotifyEmailSchema } from '@seatlock/contracts';
import { packEnvelope } from './envelope.js';
import { WorkQueue, topology } from './work-queue.js';

const meta = { correlationId: 'c', causationId: 'c' };
const task = () =>
  packEnvelope(NotifyEmailSchema, create(NotifyEmailSchema, { kind: 'HOLD_PLACED', performanceId: 'p', holdId: 'h' }), meta);

async function waitFor<T>(fn: () => T | undefined | Promise<T | undefined>, timeoutMs = 10_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v !== undefined) return v;
    if (Date.now() > deadline) throw new Error('waitFor timed out');
    await new Promise((r) => setTimeout(r, 50));
  }
}

describe('WorkQueue (live RabbitMQ)', () => {
  const opened: WorkQueue[] = [];
  const open = async () => {
    const prefix = `t-${process.env['TEST_RUN_ID'] ?? 'local'}-${randomUUID().slice(0, 6)}.`;
    const wq = new WorkQueue({ prefix, retryDelaysMs: [50, 50, 50] });
    const t = topology(prefix);
    await wq.connect([t.queues.notifyEmail]);
    opened.push(wq);
    return { wq, t };
  };
  afterEach(async () => {
    await Promise.all(opened.splice(0).map((w) => w.destroyTopologyAndClose()));
  });

  it('delivers a delayed message once, not before the delay', async () => {
    const { wq, t } = await open();
    const seen: number[] = [];
    const start = Date.now();
    await wq.consume(t.queues.notifyEmail, async () => { seen.push(Date.now() - start); });
    await wq.publish(t.queues.notifyEmail.routingKey, task(), { delayMs: 500 });
    await waitFor(() => (seen.length > 0 ? true : undefined));
    expect(seen).toHaveLength(1);
    expect(seen[0]).toBeGreaterThanOrEqual(450);
  });

  it('retries with x-retry-count then dead-letters; later messages still flow', async () => {
    const { wq, t } = await open();
    const counts: number[] = [];
    let ok = 0;
    await wq.consume(t.queues.notifyEmail, async (_env, raw) => {
      const rc = Number(raw.properties.headers?.['x-retry-count'] ?? 0);
      if (raw.properties.messageId === 'poison') { counts.push(rc); throw new Error('boom'); }
      ok++;
    });
    const poison = task();
    await wq.publish(t.queues.notifyEmail.routingKey, poison, { messageId: 'poison' });
    await waitFor(() => (counts.length === 4 ? true : undefined)); // 1 initial + 3 retries
    expect(counts).toEqual([0, 1, 2, 3]);
    const dead = await waitFor(async () => {
      const m = await wq.peekDlq(t.queues.notifyEmail, 10);
      return m.length === 1 ? m : undefined;
    });
    expect(dead[0]?.headers['x-retry-count']).toBe(3);
    expect(dead[0]?.headers['x-death']).toBeDefined();
    await wq.publish(t.queues.notifyEmail.routingKey, task());
    await waitFor(() => (ok === 1 ? true : undefined));
  });

  it('garbage bytes end up in the DLQ without wedging the consumer', async () => {
    const { wq, t } = await open();
    await wq.consume(t.queues.notifyEmail, async () => undefined);
    await wq.publishRaw(t.queues.notifyEmail.routingKey, Buffer.from([1, 2, 3, 255, 255]));
    const dead = await waitFor(async () => {
      const m = await wq.peekDlq(t.queues.notifyEmail, 10);
      return m.length === 1 ? m : undefined;
    });
    expect(dead).toHaveLength(1);
  });

  it('requeueDlq moves dead letters back to the work queue', async () => {
    const { wq, t } = await open();
    let fail = true;
    let delivered = 0;
    await wq.consume(t.queues.notifyEmail, async () => { if (fail) throw new Error('x'); delivered++; });
    await wq.publish(t.queues.notifyEmail.routingKey, task(), { messageId: 'm1' });
    await waitFor(async () => ((await wq.peekDlq(t.queues.notifyEmail, 10)).length === 1 ? true : undefined));
    fail = false;
    expect(await wq.requeueDlq(t.queues.notifyEmail)).toBe(1);
    await waitFor(() => (delivered === 1 ? true : undefined));
    expect(await wq.peekDlq(t.queues.notifyEmail, 10)).toHaveLength(0);
  });
});
```

- [ ] **Step 3: Run to verify failure** — `pnpm nx test @seatlock/messaging` → FAIL (`work-queue.js` missing).

- [ ] **Step 4: Implement `libs/messaging/src/lib/work-queue.ts`**

```ts
// The only place amqplib is imported. Owns topology, publish, and consume-with-retry for
// RabbitMQ work queues. See .claude/rules/messaging.md#rabbitmq-topology.
//
// Retry: a failing message is acked and republished to the delayed exchange with an escalating
// x-delay and x-retry-count+1; once retries are exhausted it is nack'd (requeue=false) so the
// queue's dead-letter-exchange routes it to the DLQ.

import amqp from 'amqplib';
import type { Channel, ConfirmChannel, ConsumeMessage } from 'amqplib';
import type { Envelope } from '@seatlock/contracts';
import { unpackEnvelope, type PackedEnvelope } from './envelope.js';

export const RETRY_DELAYS_MS = [1_000, 5_000, 30_000] as const;
const DEFAULT_PREFETCH = 10;

export interface QueueSpec {
  readonly name: string;
  readonly routingKey: string;
}

export function topology(prefix = '') {
  const p = (s: string) => `${prefix}${s}`;
  const spec = (queue: string, routingKey: string): QueueSpec => ({ name: p(queue), routingKey });
  return {
    work: p('seatlock.work'),
    delayed: p('seatlock.delayed'),
    dlx: p('seatlock.dlx'),
    queues: {
      holdExpire: spec('q.hold.expire', 'hold.expire'),
      notifyEmail: spec('q.notify.email', 'notify.email'),
    },
  };
}

function dlqName(queue: QueueSpec): string {
  return queue.name.replace('q.', 'q.dlq.');
}
function dlqKey(queue: QueueSpec): string {
  return `dlq.${queue.routingKey}`;
}

export interface PublishOptions {
  readonly delayMs?: number;
  readonly retryCount?: number;
  readonly messageId?: string;
  readonly headers?: Record<string, unknown>;
}

export interface DeadLetter {
  readonly messageId: string | undefined;
  readonly headers: Record<string, unknown>;
  readonly body: Buffer;
}

type Connection = Awaited<ReturnType<typeof amqp.connect>>;

export class WorkQueue {
  private readonly names: ReturnType<typeof topology>;
  private readonly retryDelaysMs: readonly number[];
  private readonly url: string;
  private conn?: Connection;
  private pub?: ConfirmChannel;
  private declared: readonly QueueSpec[] = [];
  private readonly consumerChannels: Channel[] = [];

  constructor(opts: { url?: string; prefix?: string; retryDelaysMs?: readonly number[] } = {}) {
    this.url = opts.url ?? process.env['RABBITMQ_URL'] ?? 'amqp://seatlock:seatlock@localhost:5672';
    this.names = topology(opts.prefix ?? '');
    this.retryDelaysMs = opts.retryDelaysMs ?? RETRY_DELAYS_MS;
  }

  /** Connects and idempotently declares exchanges + the given queues (and their DLQs). */
  async connect(queues: readonly QueueSpec[]): Promise<void> {
    this.conn = await amqp.connect(this.url);
    this.pub = await this.conn.createConfirmChannel();
    const { work, delayed, dlx } = this.names;
    await this.pub.assertExchange(work, 'topic', { durable: true });
    await this.pub.assertExchange(dlx, 'topic', { durable: true });
    await this.pub.assertExchange(delayed, 'x-delayed-message', {
      durable: true,
      arguments: { 'x-delayed-type': 'topic' },
    });
    for (const q of queues) {
      await this.pub.assertQueue(q.name, {
        durable: true,
        arguments: { 'x-dead-letter-exchange': dlx, 'x-dead-letter-routing-key': dlqKey(q) },
      });
      await this.pub.bindQueue(q.name, work, q.routingKey);
      await this.pub.bindQueue(q.name, delayed, q.routingKey);
      await this.pub.assertQueue(dlqName(q), { durable: true });
      await this.pub.bindQueue(dlqName(q), dlx, dlqKey(q));
    }
    this.declared = queues;
  }

  publish(routingKey: string, packed: PackedEnvelope, opts: PublishOptions = {}): Promise<void> {
    return this.publishRaw(routingKey, Buffer.from(packed.bytes), {
      ...opts,
      headers: { ...packed.headers, ...opts.headers },
      messageId: opts.messageId ?? packed.eventId,
    });
  }

  async publishRaw(routingKey: string, body: Buffer, opts: PublishOptions = {}): Promise<void> {
    const ch = this.requirePub();
    const headers: Record<string, unknown> = { ...opts.headers };
    if (opts.retryCount !== undefined) headers['x-retry-count'] = opts.retryCount;
    const delayed = opts.delayMs !== undefined && opts.delayMs > 0;
    if (delayed) headers['x-delay'] = opts.delayMs;
    else delete headers['x-delay'];
    ch.publish(delayed ? this.names.delayed : this.names.work, routingKey, body, {
      persistent: true,
      headers,
      ...(opts.messageId ? { messageId: opts.messageId } : {}),
    });
    await ch.waitForConfirms();
  }

  async consume(
    queue: QueueSpec,
    handler: (envelope: Envelope, raw: ConsumeMessage) => Promise<void>,
    opts: { prefetch?: number } = {},
  ): Promise<void> {
    if (!this.conn) throw new Error('WorkQueue.connect() first');
    const ch = await this.conn.createChannel();
    this.consumerChannels.push(ch);
    await ch.prefetch(opts.prefetch ?? DEFAULT_PREFETCH);
    await ch.consume(queue.name, (msg) => {
      if (!msg) return;
      void this.handle(ch, queue, msg, handler);
    });
  }

  private async handle(
    ch: Channel,
    queue: QueueSpec,
    msg: ConsumeMessage,
    handler: (envelope: Envelope, raw: ConsumeMessage) => Promise<void>,
  ): Promise<void> {
    try {
      await handler(unpackEnvelope(msg.content), msg);
      ch.ack(msg);
    } catch {
      const retryCount = Number(msg.properties.headers?.['x-retry-count'] ?? 0);
      const delay = this.retryDelaysMs[retryCount];
      if (delay === undefined) {
        ch.nack(msg, false, false); // exhausted -> DLX -> DLQ
        return;
      }
      try {
        await this.publishRaw(queue.routingKey, msg.content, {
          delayMs: delay,
          retryCount: retryCount + 1,
          headers: msg.properties.headers,
          ...(msg.properties.messageId ? { messageId: msg.properties.messageId as string } : {}),
        });
        ch.ack(msg);
      } catch {
        ch.nack(msg, false, true); // couldn't schedule the retry: put it back, don't lose it
      }
    }
  }

  /** Reads up to `max` dead letters without removing them. */
  async peekDlq(queue: QueueSpec, max: number): Promise<DeadLetter[]> {
    const ch = await this.requireConn().createChannel();
    try {
      const out: DeadLetter[] = [];
      const taken: ConsumeMessage[] = [];
      for (let i = 0; i < max; i++) {
        const m = await ch.get(dlqName(queue), { noAck: false });
        if (!m) break;
        taken.push(m);
        out.push({ messageId: m.properties.messageId as string | undefined, headers: m.properties.headers ?? {}, body: m.content });
      }
      for (const m of taken) ch.nack(m, false, true);
      return out;
    } finally {
      await ch.close();
    }
  }

  /** Moves every dead letter back to the work exchange (retry count reset). Returns how many. */
  async requeueDlq(queue: QueueSpec): Promise<number> {
    const ch = await this.requireConn().createChannel();
    try {
      let n = 0;
      for (;;) {
        const m = await ch.get(dlqName(queue), { noAck: false });
        if (!m) return n;
        const headers = { ...m.properties.headers };
        delete headers['x-retry-count'];
        delete headers['x-death'];
        await this.publishRaw(queue.routingKey, m.content, {
          headers,
          ...(m.properties.messageId ? { messageId: m.properties.messageId as string } : {}),
        });
        ch.ack(m);
        n++;
      }
    } finally {
      await ch.close();
    }
  }

  async close(): Promise<void> {
    await Promise.all(this.consumerChannels.splice(0).map((c) => c.close().catch(() => undefined)));
    await this.pub?.close().catch(() => undefined);
    await this.conn?.close().catch(() => undefined);
  }

  /** Test cleanup: drop this instance's queues/exchanges (prefix-scoped), then close. */
  async destroyTopologyAndClose(): Promise<void> {
    const ch = this.pub;
    if (ch) {
      for (const q of this.declared) {
        await ch.deleteQueue(q.name).catch(() => undefined);
        await ch.deleteQueue(dlqName(q)).catch(() => undefined);
      }
      for (const ex of [this.names.work, this.names.delayed, this.names.dlx]) {
        await ch.deleteExchange(ex).catch(() => undefined);
      }
    }
    await this.close();
  }

  private requirePub(): ConfirmChannel {
    if (!this.pub) throw new Error('WorkQueue.connect() first');
    return this.pub;
  }
  private requireConn(): Connection {
    if (!this.conn) throw new Error('WorkQueue.connect() first');
    return this.conn;
  }
}
```

Note: `import amqp from 'amqplib'` is a CJS default import under ESM; if `tsc`/webpack complains about named exports, follow `libs/messaging/src/lib/confluent-kafka.ts`'s default-import pattern and record any gotcha in `.claude/rules/messaging.md`.

- [ ] **Step 5: Export** — add `export * from './lib/work-queue.js';` to `libs/messaging/src/index.ts`.

- [ ] **Step 6: Run to verify pass** — `docker compose --profile queues up -d rabbitmq && pnpm nx test @seatlock/messaging` → PASS. Re-run once more to confirm no flakiness/leftover queues (`curl -s -u seatlock:seatlock localhost:15672/api/queues | jq 'map(select(.name|startswith("t-")))|length'` → `0`).

- [ ] **Step 7: Commit**

```bash
git add libs/messaging pnpm-lock.yaml
git commit -m "feat(messaging): WorkQueue — RabbitMQ topology, delayed retry and DLQ"
```

---

### Task 7: `workflow` service

**Goal:** New stateless `apps/workflow` that arms hold-expiry timers, turns fired timers into `ExpireHold` commands, and sends `log`-driver notifications.

**Files:**
- Create: `apps/workflow/package.json`, `tsconfig.json`, `tsconfig.app.json`, `vitest.config.mts`, `eslint.config.mjs`, `webpack.config.js`, `CLAUDE.md`, `src/main.ts`, `src/assets/.gitkeep`, `src/app/app.module.ts`, `src/app/health.controller.ts`, `src/app/stats.ts`, `src/app/timer.ts`, `src/app/event-handler.ts`, `src/app/expire-consumer.ts`, `src/app/notify-consumer.ts`
- Test: `apps/workflow/src/app/timer.spec.ts`, `apps/workflow/src/app/event-handler.spec.ts`
- Copy structure from: `apps/projector` (same layout; webpack `externals` for `@confluentinc/kafka-javascript` only — no TypeORM/pg)

**Acceptance Criteria:**
- [ ] `pnpm nx serve @seatlock/workflow` builds and serves; `GET :3003/health` → `{"status":"ok","timersArmed":0}`
- [ ] `timerDelayMs(expiresAtMs, nowMs)` = `max(0, expiresAtMs-nowMs) + 1000`
- [ ] `SeatsHeld` with `expiresAtMs` publishes one `HoldExpiryTimer` (routing key `hold.expire`, `delayMs` from `timerDelayMs`) and one `NotifyEmail{kind:'HOLD_PLACED'}`; without `expiresAtMs` publishes no timer but still the notification
- [ ] `HoldExpired` publishes `NotifyEmail{kind:'HOLD_EXPIRED'}`; every other event type publishes nothing
- [ ] Fired timer → one `ExpireHold` on `seatlock.commands.v1`, key = performanceId, partition `partitionForKey(performanceId, DEV_PARTITION_COUNT)`, `causationId` = the timer's `eventId`
- [ ] `NOTIFICATION_DRIVER` other than `log` aborts startup with an explicit error
- [ ] Nx tag `type:app`; `./x check` passes; boundaries lint passes (no amqplib, no app imports)

**Verify:** `pnpm nx run-many -t test,lint,typecheck --projects=@seatlock/workflow` → pass; `pnpm nx serve @seatlock/workflow` with infra+queues up → `curl -s localhost:3003/health` shows `timersArmed`

**Steps:**

- [ ] **Step 1: Scaffold** — copy `apps/projector/{package.json,tsconfig.json,tsconfig.app.json,vitest.config.mts,eslint.config.mjs,webpack.config.js,src/assets}` to `apps/workflow/`; rename `projector` → `workflow` everywhere in the copies (package name `@seatlock/workflow`, vitest `name`/`cacheDir`, Nx `buildTarget`/prune outputs, tsconfig references). Dependencies: `@nestjs/common`, `@nestjs/core`, `@nestjs/platform-express`, `reflect-metadata`, `rxjs`, `tslib`, `@seatlock/{logging,messaging,seat-map-codec}` as `workspace:*`; devDeps `@seatlock/{contracts,domain}`. Drop the `typeorm`/`pg` externals and the persistence reference. Then `pnpm install`.

- [ ] **Step 2: Failing unit tests** — `timer.spec.ts`:

```ts
import { describe, expect, it } from 'vitest';
import { TIMER_MARGIN_MS, timerDelayMs } from './timer.js';

describe('timerDelayMs', () => {
  it('adds the margin to the remaining time', () => {
    expect(timerDelayMs(10_000, 4_000)).toBe(6_000 + TIMER_MARGIN_MS);
  });
  it('never goes negative for an already-expired hold', () => {
    expect(timerDelayMs(1_000, 9_000)).toBe(TIMER_MARGIN_MS);
  });
});
```

`event-handler.spec.ts` (fake `WorkQueue` capturing `publish` calls; build a Kafka `Message` whose `value` is `encodeEvent(...).bytes`):

```ts
import { describe, expect, it, vi } from 'vitest';
import { unpackEnvelope, type Message, type WorkQueue } from '@seatlock/messaging';
import { encodeEvent } from '@seatlock/seat-map-codec';
import type { DomainEvent } from '@seatlock/domain';
import { createEventHandler } from './event-handler.js';
import { stats } from './stats.js';

const meta = { correlationId: 'c', causationId: 'c' };
const msg = (e: DomainEvent) => ({ value: Buffer.from(encodeEvent(e, meta).bytes), offset: 1, partition: 0 }) as unknown as Message;

function setup() {
  const publish = vi.fn().mockResolvedValue(undefined);
  const handler = createEventHandler({ publish } as unknown as WorkQueue);
  return { publish, handler };
}

describe('event handler', () => {
  it('arms a timer and notifies on SeatsHeld with expiry', async () => {
    stats.timersArmed = 0;
    const { publish, handler } = setup();
    await handler(msg({ type: 'SeatsHeld', performanceId: 'p', seatIds: ['A-1'], holdId: 'h', heldAtMs: 1, expiresAtMs: Date.now() + 5000 }));
    expect(publish.mock.calls.map((c) => c[0])).toEqual(['hold.expire', 'notify.email']);
    expect(publish.mock.calls[0]?.[2].delayMs).toBeGreaterThan(5000);
    expect(stats.timersArmed).toBe(1);
  });
  it('only notifies on SeatsHeld without expiry', async () => {
    const { publish, handler } = setup();
    await handler(msg({ type: 'SeatsHeld', performanceId: 'p', seatIds: ['A-1'], holdId: 'h', heldAtMs: 1 }));
    expect(publish.mock.calls.map((c) => c[0])).toEqual(['notify.email']);
  });
  it('notifies HOLD_EXPIRED on HoldExpired', async () => {
    const { publish, handler } = setup();
    await handler(msg({ type: 'HoldExpired', performanceId: 'p', seatIds: ['A-1'], holdId: 'h' }));
    expect(publish).toHaveBeenCalledTimes(1);
    const env = unpackEnvelope(publish.mock.calls[0]?.[1].bytes);
    expect(env.type).toBe('seatlock.v1.NotifyEmail');
  });
  it('ignores everything else', async () => {
    const { publish, handler } = setup();
    await handler(msg({ type: 'HoldExpireRejected', performanceId: 'p', holdId: 'h', reason: 'HOLD_NOT_FOUND' }));
    await handler(msg({ type: 'SeatsHeldRejected', performanceId: 'p', seatIds: ['A-1'], holdId: 'h', reason: 'SEAT_UNKNOWN' }));
    expect(publish).not.toHaveBeenCalled();
  });
});
```

Run: `pnpm nx test @seatlock/workflow` → FAIL (modules missing).

- [ ] **Step 3: Implement** — `src/app/stats.ts`:

```ts
// ponytail: module-level counter; /health exposes it so tests can tell a timer was armed.
export const stats = { timersArmed: 0 };
```

`src/app/timer.ts`:

```ts
// Margin past expiresAt so a slightly-early broker timer or small clock skew does not make the
// writer answer NOT_YET_EXPIRED. ponytail: no re-arm on rejection; add if cross-host skew appears.
export const TIMER_MARGIN_MS = 1_000;

export function timerDelayMs(expiresAtMs: number, nowMs: number): number {
  return Math.max(0, expiresAtMs - nowMs) + TIMER_MARGIN_MS;
}
```

`src/app/event-handler.ts`:

```ts
import { create } from '@bufbuild/protobuf';
import { HoldExpiryTimerSchema, NotifyEmailSchema } from '@seatlock/contracts';
import { createLogger, runWithCorrelation } from '@seatlock/logging';
import { packEnvelope, topology, unpackEnvelope, type Message, type WorkQueue } from '@seatlock/messaging';
import { decodeEvent } from '@seatlock/seat-map-codec';
import { stats } from './stats.js';
import { timerDelayMs } from './timer.js';

const log = createLogger({ service: 'workflow' });
const { queues } = topology();

export function createEventHandler(queue: WorkQueue): (message: Message) => Promise<void> {
  return async (message) => {
    if (!message.value) return;
    const envelope = unpackEnvelope(message.value);
    const event = decodeEvent(envelope);
    if (!event) return;
    const meta = { correlationId: envelope.correlationId, causationId: envelope.eventId };

    await runWithCorrelation(meta, async () => {
      switch (event.type) {
        case 'SeatsHeld':
          if (event.expiresAtMs !== undefined) {
            await queue.publish(
              queues.holdExpire.routingKey,
              packEnvelope(
                HoldExpiryTimerSchema,
                create(HoldExpiryTimerSchema, {
                  performanceId: event.performanceId,
                  holdId: event.holdId,
                  expiresAtMs: BigInt(event.expiresAtMs),
                }),
                meta,
              ),
              { delayMs: timerDelayMs(event.expiresAtMs, Date.now()) },
            );
            stats.timersArmed++;
          }
          await notify(queue, 'HOLD_PLACED', event.performanceId, event.holdId, event.seatIds, meta);
          break;
        case 'HoldExpired':
          await notify(queue, 'HOLD_EXPIRED', event.performanceId, event.holdId, event.seatIds, meta);
          break;
        default:
          return;
      }
      log.info({ eventType: event.type, performanceId: event.performanceId }, 'workflow handled event');
    });
  };
}

function notify(
  queue: WorkQueue,
  kind: string,
  performanceId: string,
  holdId: string,
  seatIds: readonly string[],
  meta: { correlationId: string; causationId: string },
): Promise<void> {
  return queue.publish(
    queues.notifyEmail.routingKey,
    packEnvelope(NotifyEmailSchema, create(NotifyEmailSchema, { kind, performanceId, holdId, seatIds: [...seatIds] }), meta),
  );
}
```

`src/app/expire-consumer.ts`:

```ts
import { HoldExpiryTimerSchema, type Envelope } from '@seatlock/contracts';
import { createLogger } from '@seatlock/logging';
import {
  COMMANDS_TOPIC,
  DEV_PARTITION_COUNT,
  partitionForKey,
  unpackPayload,
  type KafkaProducer,
} from '@seatlock/messaging';
import { encodeCommand, keyForCommand } from '@seatlock/seat-map-codec';

const log = createLogger({ service: 'workflow' });

export function createExpireHandler(producer: KafkaProducer): (envelope: Envelope) => Promise<void> {
  return async (envelope) => {
    const timer = unpackPayload(envelope, HoldExpiryTimerSchema);
    const command = {
      type: 'ExpireHold' as const,
      performanceId: timer.performanceId,
      holdId: timer.holdId,
      nowMs: Date.now(),
    };
    const key = keyForCommand(command);
    const packed = encodeCommand(command, { correlationId: envelope.correlationId, causationId: envelope.eventId });
    await producer.send(COMMANDS_TOPIC, key, packed, partitionForKey(key, DEV_PARTITION_COUNT));
    log.info({ performanceId: command.performanceId, holdId: command.holdId }, 'ExpireHold sent');
  };
}
```

`src/app/notify-consumer.ts`:

```ts
import { NotifyEmailSchema, type Envelope } from '@seatlock/contracts';
import { createLogger } from '@seatlock/logging';
import { unpackPayload } from '@seatlock/messaging';

const log = createLogger({ service: 'workflow' });

/** Fails fast on anything but the `log` driver (smtp/fcm arrive with their own phase). */
export function assertNotificationDriver(): void {
  const driver = process.env['NOTIFICATION_DRIVER'] ?? 'log';
  if (driver !== 'log') throw new Error(`NOTIFICATION_DRIVER "${driver}" is not implemented; only "log" is`);
}

export async function sendNotification(envelope: Envelope): Promise<void> {
  const n = unpackPayload(envelope, NotifyEmailSchema);
  log.info(
    { driver: 'log', kind: n.kind, performanceId: n.performanceId, holdId: n.holdId, seatIds: n.seatIds },
    'notification sent',
  );
}
```

`src/app/health.controller.ts`:

```ts
import { Controller, Get } from '@nestjs/common';
import { stats } from './stats.js';

@Controller('health')
export class HealthController {
  @Get()
  health() {
    return { status: 'ok', timersArmed: stats.timersArmed };
  }
}
```

`src/app/app.module.ts` — same as projector's (`controllers: [HealthController]`).

`src/main.ts`:

```ts
// workflow: stateless. Timers live in RabbitMQ; hold events come from Kafka. HTTP is health only.
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import {
  EVENTS_TOPIC,
  EventConsumer,
  KafkaProducer,
  WorkQueue,
  consumerGroup,
  topology,
} from '@seatlock/messaging';
import { AppModule } from './app/app.module.js';
import { createEventHandler } from './app/event-handler.js';
import { createExpireHandler } from './app/expire-consumer.js';
import { assertNotificationDriver, sendNotification } from './app/notify-consumer.js';

async function bootstrap() {
  assertNotificationDriver();
  const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
  // Prefix/group/topic overrides exist for integration tests only (same pattern as projector's PROJECTOR_EVENTS_TOPIC).
  const prefix = process.env['WORK_QUEUE_PREFIX'] ?? '';
  const { queues } = topology(prefix);

  const queue = new WorkQueue({ prefix });
  await queue.connect([queues.holdExpire, queues.notifyEmail]);

  const producer = new KafkaProducer({ 'bootstrap.servers': brokers });
  await producer.connect();

  await queue.consume(queues.holdExpire, createExpireHandler(producer));
  await queue.consume(queues.notifyEmail, sendNotification);

  const consumer = new EventConsumer({
    brokers,
    groupId: consumerGroup('workflow', process.env['WORKFLOW_GROUP_PURPOSE'] ?? 'holds'),
    topic: process.env['WORKFLOW_EVENTS_TOPIC'] ?? EVENTS_TOPIC,
    onMessage: createEventHandler(queue),
  });
  await consumer.start();

  const app = await NestFactory.create(AppModule);
  const shutdown = async () => {
    await consumer.stop();
    await queue.close();
    await producer.disconnect();
    process.exit(0);
  };
  process.on('SIGTERM', () => void shutdown());
  process.on('SIGINT', () => void shutdown());

  const port = process.env['PORT'] ?? 3003;
  await app.listen(port);
  Logger.log(`workflow health on http://localhost:${port}/health`);
}

bootstrap();
```

Note: `createEventHandler` uses `topology()` with no prefix only for routing *keys* (keys are prefix-independent) — correct, since `WorkQueue` prefixes exchanges.

- [ ] **Step 4: `apps/workflow/CLAUDE.md`** (<30 lines): responsibility; owns queues `q.hold.expire`, `q.notify.email` and Kafka group `seatlock.workflow.holds`; never reads seat state or writes events; env (`WORK_QUEUE_PREFIX`, `WORKFLOW_EVENTS_TOPIC`, `WORKFLOW_GROUP_PURPOSE` test-only); gotcha: resetting the group re-sends notifications (at-least-once), never reset it casually; timer delay margin.

- [ ] **Step 5: Verify** — `pnpm install && pnpm nx run-many -t test,lint,typecheck --projects=@seatlock/workflow` → PASS. Then with `./x up infra` (or compose `infra` + `queues` profiles) running: `pnpm nx serve @seatlock/workflow` and `curl -s localhost:3003/health`.

- [ ] **Step 6: Commit**

```bash
git add apps/workflow pnpm-lock.yaml
git commit -m "feat(workflow): arm hold-expiry timers, issue ExpireHold, log notifications"
```

---

### Task 8: End-to-end expiry test (incl. workflow killed mid-wait)

**Goal:** Prove against the real stack that a held seat is freed by TTL, that a restart of `workflow` mid-wait does not lose the expiry, and that a duplicate/stale expiry cannot hurt.

**Files:**
- Create: `apps/workflow/test/expiry.integration.spec.ts`, `apps/workflow/test/test-helpers.ts`

**Acceptance Criteria:**
- [ ] Hold with `ttlSeconds: 2` → polled until `HoldExpired` for that `holdId` is on `events.v1`, then a new `HoldSeats` by another `holdId` on the same seat yields `SeatsHeld` (not `SeatsHeldRejected`)
- [ ] With `ttlSeconds: 8`: after `/health.timersArmed >= 1`, workflow is SIGKILLed (process group), restarted; `HoldExpired` still appears
- [ ] Publishing a hand-made second `ExpireHold` for the already-expired hold yields `HoldExpireRejected(HOLD_NOT_FOUND)` and does not free a later holder
- [ ] No `sleep` for synchronization — polling with deadlines only; all services killed in `afterAll`; test passes twice in a row

**Verify:** `./x up infra && docker compose --profile queues up -d rabbitmq && pnpm nx test @seatlock/workflow` → expiry spec passes, twice

**Steps:**

- [ ] **Step 1: `test/test-helpers.ts`** — port the spawn/health/kill pattern from `apps/projector/test/independent-projections.integration.spec.ts` (lines for `REPO_ROOT`, `NX_BIN`, `childEnv`, spawn, kill) into reusable functions:

```ts
import { ChildProcess, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const REPO_ROOT = path.resolve(fileURLToPath(new URL('.', import.meta.url)), '../../..');
const NX_BIN = path.join(REPO_ROOT, 'node_modules/.bin/nx');

export const brokers = () => process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
export const testRunId = () => process.env['TEST_RUN_ID'] ?? `local-${randomUUID().slice(0, 8)}`;

export function spawnService(project: string, env: Record<string, string>): ChildProcess {
  // nx's recursive-invocation guard refuses a nested serve if NX_* leaks through.
  const clean = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('NX_')));
  return spawn(NX_BIN, ['run', `${project}:serve`], {
    cwd: REPO_ROOT,
    env: { ...clean, ...env },
    stdio: 'ignore',
    detached: true,
  });
}

export function killGroup(child: ChildProcess | undefined): void {
  if (child?.pid) {
    try { process.kill(-child.pid, 'SIGKILL'); } catch { /* already gone */ }
  }
}

export async function waitFor<T>(fn: () => T | undefined | Promise<T | undefined>, timeoutMs: number, what: string): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v !== undefined) return v;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 100));
  }
}

export async function health(port: number): Promise<Record<string, unknown> | undefined> {
  try {
    const res = await fetch(`http://localhost:${port}/health`);
    return res.ok ? ((await res.json()) as Record<string, unknown>) : undefined;
  } catch {
    return undefined;
  }
}
```

- [ ] **Step 2: Write the spec** — `test/expiry.integration.spec.ts`:

```ts
import { create } from '@bufbuild/protobuf';
import type { ChildProcess } from 'node:child_process';
import { afterAll, describe, expect, it } from 'vitest';
import { ExpireHoldSchema, HoldSeatsSchema, SeedPerformanceSchema } from '@seatlock/contracts';
import type { DomainEvent } from '@seatlock/domain';
import {
  COMMANDS_TOPIC, DEV_PARTITION_COUNT, EVENTS_TOPIC, KafkaProducer, WorkQueue,
  packEnvelope, partitionForKey, replayPartitionToEnd, unpackEnvelope,
} from '@seatlock/messaging';
import { decodeEvent } from '@seatlock/seat-map-codec';
import { brokers, health, killGroup, spawnService, testRunId, waitFor } from './test-helpers.js';

const meta = { correlationId: 'c', causationId: 'c' };
const prefix = `t-${testRunId()}.`;
const children: ChildProcess[] = [];

async function eventsFor(performanceId: string): Promise<DomainEvent[]> {
  const out: DomainEvent[] = [];
  await replayPartitionToEnd({
    brokers: brokers(), topic: EVENTS_TOPIC, fromOffset: 0,
    partition: partitionForKey(performanceId, DEV_PARTITION_COUNT),
    onMessage: (m) => {
      if (!m.value) return;
      const e = decodeEvent(unpackEnvelope(m.value));
      if (e && e.performanceId === performanceId) out.push(e);
    },
  });
  return out;
}

function workflowEnv() {
  return {
    PORT: '3003',
    WORK_QUEUE_PREFIX: prefix,
    WORKFLOW_GROUP_PURPOSE: `holds-${testRunId()}`,
  };
}

async function startWorkflow() {
  const c = spawnService('@seatlock/workflow', workflowEnv());
  children.push(c);
  await waitFor(() => health(3003), 120_000, 'workflow health');
  return c;
}

describe('hold expiry end to end', () => {
  afterAll(() => children.forEach(killGroup));

  async function setup(label: string) {
    const performanceId = `${testRunId()}-${label}`;
    const partition = partitionForKey(performanceId, DEV_PARTITION_COUNT);
    const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
    await producer.connect();
    const send = <T extends Parameters<typeof packEnvelope>[0]>(schema: T, msg: Parameters<typeof packEnvelope>[1]) =>
      producer.send(COMMANDS_TOPIC, performanceId, packEnvelope(schema, msg, meta), partition);
    await send(SeedPerformanceSchema, create(SeedPerformanceSchema, {
      performanceId, requestedAtMs: BigInt(Date.now()),
      seats: [{ seatId: 'A-1', section: 's', priceTierId: 't' }],
    }));
    const hold = (holdId: string, ttlSeconds: number) =>
      send(HoldSeatsSchema, create(HoldSeatsSchema, {
        performanceId, seatIds: ['A-1'], holdId, idempotencyKey: holdId,
        requestedAtMs: BigInt(Date.now()), ttlSeconds,
      }));
    return { performanceId, partition, producer, send, hold };
  }

  it('frees the seat after the TTL, ignores stale expiries, survives a workflow restart', async () => {
    const writer = spawnService('@seatlock/seat-writer', { PORT: '3004' });
    children.push(writer);
    await waitFor(() => health(3004), 120_000, 'seat-writer health');
    let wf = await startWorkflow();

    // 1) basic expiry
    const a = await setup('basic');
    await a.hold('h1', 2);
    await waitFor(async () => (await eventsFor(a.performanceId)).find((e) => e.type === 'HoldExpired' && e.holdId === 'h1'), 60_000, 'HoldExpired h1');
    await a.hold('h2', 600);
    await waitFor(async () => (await eventsFor(a.performanceId)).find((e) => e.type === 'SeatsHeld' && e.holdId === 'h2'), 30_000, 'SeatsHeld h2');

    // 2) stale duplicate ExpireHold for h1 must not free h2's seat
    await a.send(ExpireHoldSchema, create(ExpireHoldSchema, { performanceId: a.performanceId, holdId: 'h1', nowMs: BigInt(Date.now() + 10_000) }));
    await waitFor(async () => (await eventsFor(a.performanceId)).find((e) => e.type === 'HoldExpireRejected' && e.holdId === 'h1' && e.reason === 'HOLD_NOT_FOUND'), 30_000, 'HOLD_NOT_FOUND rejection');
    const afterStale = await eventsFor(a.performanceId);
    expect(afterStale.filter((e) => e.type === 'HoldExpired' && e.holdId === 'h2')).toHaveLength(0);

    // 3) kill workflow after the timer is armed, restart, expiry still fires
    const b = await setup('restart');
    const armedBefore = Number((await health(3003))?.['timersArmed'] ?? 0);
    await b.hold('h3', 8);
    await waitFor(async () => { const h = await health(3003); return Number(h?.['timersArmed'] ?? 0) > armedBefore ? true : undefined; }, 30_000, 'timer armed');
    killGroup(wf);
    await waitFor(async () => ((await health(3003)) === undefined ? true : undefined), 30_000, 'workflow down');
    wf = await startWorkflow();
    await waitFor(async () => (await eventsFor(b.performanceId)).find((e) => e.type === 'HoldExpired' && e.holdId === 'h3'), 60_000, 'HoldExpired h3 after restart');
  }, 300_000);

  it('uses an isolated queue prefix (does not touch production queues)', async () => {
    expect(prefix.startsWith('t-')).toBe(true);
  });
});
```

Add `afterAll` cleanup of the prefixed topology: open a `WorkQueue({ prefix })`, `connect([topology(prefix).queues.holdExpire, topology(prefix).queues.notifyEmail])`, `destroyTopologyAndClose()`. (Import `topology` from `@seatlock/messaging`.) Remove the trivial last `it` if it adds nothing once cleanup exists.

Known test hazard: `eventsFor` rereads the partition from 0 every poll — fine for dev topic sizes; if slow, pass `fromOffset` of the last-seen offset.

- [ ] **Step 3: Run** — `./x up infra && docker compose --profile queues up -d rabbitmq && pnpm nx test @seatlock/workflow` → PASS; run a second time → PASS. Confirm no stray processes: `pgrep -af "nx run @seatlock"` empty after the run.

- [ ] **Step 4: Fix real bugs found.** If the restart case fails, inspect: timer lost (publisher confirm?), group re-arm duplicates (acceptable, rejected harmlessly), consumer not re-attached. Fix root cause in the owning task's files, not in the test.

- [ ] **Step 5: Run the concurrency-auditor agent** on `libs/domain` + `apps/seat-writer` changes (project rule: after any change to those). Address findings or record why not.

- [ ] **Step 6: Commit**

```bash
git add apps/workflow/test
git commit -m "test(workflow): end-to-end hold expiry incl. workflow restart and stale expiry"
```

---

### Task 9: `./x dlq` and docs

**Goal:** Operator CLI for DLQs; rules/spec/state docs updated to match what was built.

**Files:**
- Create: `tools/scripts/src/dlq.ts`
- Modify: `x`, `.claude/rules/messaging.md`, `.claude/rules/infra.md` (if not fully done in Task 5), `.claude/rules/roadmap.md`, `CLAUDE.md` (STATE), `docs/superpowers/specs/2026-11-18-phase4-work-queues-design.md` (idempotency-cache deviation, timer margin decision)

**Acceptance Criteria:**
- [ ] `./x dlq` prints, per queue, the DLQ depth and for each of the first 20 messages: messageId, `x-retry-count`, first `x-death` reason
- [ ] `./x dlq requeue <hold.expire|notify.email>` moves all dead letters back and prints the count
- [ ] `./x help` documents `dlq`; stale "Phase 1 adds: … dlq" wording corrected
- [ ] `messaging.md` records: amqplib/webpack findings (if any), retry delays, `x-retry-count`, DLQ naming, `WORK_QUEUE_PREFIX`; `CLAUDE.md` STATE moves to Phase 4 done; roadmap row 4 + a "Phase 4 — closing notes" section listing only things found by actually running
- [ ] Spec updated: ExpireHold not in idempotency cache; margin decision

**Verify:** with a dead letter present (publish garbage via a one-off script or the Task 6 test pattern): `./x dlq` shows it; `./x dlq requeue notify.email` → `requeued 1`; `./x dlq` → empty

**Steps:**

- [ ] **Step 1: `tools/scripts/src/dlq.ts`** (model on `tools/scripts/src/lag.ts` for imports/exit codes):

```ts
import { WorkQueue, topology } from '@seatlock/messaging';

const { queues } = topology();
const byKey = { 'hold.expire': queues.holdExpire, 'notify.email': queues.notifyEmail } as const;
type Key = keyof typeof byKey;

async function main(): Promise<void> {
  const [sub, arg] = process.argv.slice(2);
  const wq = new WorkQueue();
  await wq.connect(Object.values(byKey));
  try {
    if (sub === 'requeue') {
      const q = byKey[arg as Key];
      if (!q) throw new Error(`usage: ./x dlq requeue <${Object.keys(byKey).join('|')}>`);
      console.log(`requeued ${await wq.requeueDlq(q)}`);
      return;
    }
    for (const [key, q] of Object.entries(byKey)) {
      const msgs = await wq.peekDlq(q, 20);
      console.log(`${key}: ${msgs.length} dead letter(s)`);
      for (const m of msgs) {
        const death = (m.headers['x-death'] as { reason?: string }[] | undefined)?.[0]?.reason ?? '?';
        console.log(`  ${m.messageId ?? '-'} retries=${String(m.headers['x-retry-count'] ?? 0)} reason=${death}`);
      }
    }
  } finally {
    await wq.close();
  }
}

main().catch((err: unknown) => { console.error(err); process.exit(1); });
```
Add `@seatlock/messaging` to `tools/scripts/package.json` if `lag.ts` imports it the same way (check and mirror).

- [ ] **Step 2: `x`** — add after the `lag)` case:

```bash
  dlq)
    pnpm exec tsx tools/scripts/src/dlq.ts "$@"
    ;;
```
and in `usage()` under `repo` add `dlq [requeue <queue>]   list RabbitMQ dead letters / move them back to the work queue`.

- [ ] **Step 3: Verify** — produce a dead letter (run the Task 6 spec's garbage-bytes scenario against the real, unprefixed `q.notify.email` via a short throwaway script in the scratchpad directory, with the workflow service stopped so nothing consumes it first… then start it, let it dead-letter) and exercise `./x dlq` and `./x dlq requeue notify.email`. Record actual output in the commit message body.

- [ ] **Step 4: Docs** — update the files listed. `CLAUDE.md` STATE: Phase `4 of 9 — work queues — done (verified: …)`, Exists adds `workflow` + `WorkQueue` + hold TTL/expiry, Next = Phase 5 awaiting approval. `roadmap.md` row 4 → done; closing notes list real findings from Tasks 5–8 only. Do not claim anything not run.

- [ ] **Step 5: Commit**

```bash
git add tools x .claude CLAUDE.md docs
git commit -m "feat(tools): ./x dlq; docs: record Phase 4 work-queue behaviour"
```

---

### Task 10: Full-stack smoke and gate

**Goal:** Prove the whole flow with real services and a real read model, and run the project gate.

**Files:** none (verification only; fixes go to the owning task's files)

**Acceptance Criteria:**
- [ ] `./x check` exits 0 on the branch
- [ ] With infra + queues + api-gateway + seat-writer + projector + workflow + realtime-gateway running: seed a performance, `POST /performances/:id/holds` → Redis `HGETALL seatmap:<id>` shows `A-1.status=HELD`; after `HOLD_TTL_SECONDS=5` (+1s margin, polled) it shows `AVAILABLE` and Postgres `seat_projection` row is `AVAILABLE` with null `hold_id`
- [ ] `logs/workflow.jsonl` contains `notification sent` lines for `HOLD_PLACED` and `HOLD_EXPIRED` for that `holdId` (readiness evidence only — state assertions above are the proof)
- [ ] Phase 3 independent-projection integration test still passes: `pnpm nx test @seatlock/projector`
- [ ] No leftover processes/containers beyond compose `infra`+`queues`

**Verify:** `./x check && pnpm nx test @seatlock/projector` → exit 0; smoke evidence captured in the closing report

**Steps:**

- [ ] **Step 1: Gate** — `./x check` → exit 0; fix and re-run on failure.

- [ ] **Step 2: Start stack** — `./x up infra` is documented but not implemented: use `docker compose --profile infra --profile queues up -d`, then `HOLD_TTL_SECONDS=5 pnpm nx run-many -t serve --projects=@seatlock/api-gateway,@seatlock/seat-writer,@seatlock/projector,@seatlock/workflow,@seatlock/realtime-gateway` (RAM budget: ~6GB; stop anything else).

- [ ] **Step 3: Drive and observe** — seed a unique performance by producing a `SeedPerformance` command (reuse the producer pattern from Task 8, via a scratchpad `tsx` script or the existing seed script if one exists — `rg -n "SeedPerformance" tools apps --glob '!*.spec.ts'`), POST the hold, then poll Redis/Postgres. Capture the actual command output.

- [ ] **Step 4: Stop everything** you started; confirm with `docker compose ps` and `pgrep -af "nx run @seatlock"`.

- [ ] **Step 5: Hand back** — report verified items with their evidence and anything not verified (browser tab grey-out is not covered unless actually performed). Do not merge or start Phase 5.
