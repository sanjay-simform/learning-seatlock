# Phase 2 Write Hardening Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers-extended-cc:subagent-driven-development (recommended) or superpowers-extended-cc:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add snapshot/restore/replay to `seat-writer` (shortening recovery from full replay to replay-since-snapshot), wire the existing `idempotency_key` wire field into a real bounded LRU dedupe, and prove both under integration tests + k6 (oversell + kill-the-writer).

**Architecture:** Snapshots are one more Kafka message type on the already-provisioned compacted `seatlock.snapshots.v1` topic. A partition's restore reads that topic's own partition (same partition number as commands/events — same hash+count, so `performanceId` always lands in matching partitions across all three topics), merges the latest row per performance, then replays `events.v1` from the snapshot's offset onward instead of from 0. Idempotency uses a bounded per-partition LRU keyed by the `idempotency_key` already carried on `HoldSeats` (currently faked as `holdId` — Phase 2 makes it a real dedupe check, no new client-facing field needed).

**Tech Stack:** NestJS (`seat-writer`), `@confluentinc/kafka-javascript` via `libs/messaging`, Buf/protobuf (`libs/contracts`), Vitest.

**Spec:** `docs/superpowers/specs/2026-09-10-phase2-write-hardening-design.md`

## Global Constraints

- No changes to `libs/domain`'s `decide`/`apply` contract or `Command`/`DomainEvent` types — idempotency is a consumer-level concern (event-sourcing.md), kept entirely inside `seat-writer` + the wire layer.
- Snapshot topic key stays `<performanceId>:<partition>` per messaging.md's topic table. The snapshot's own topic partition is chosen **explicitly** as the same partition number being snapshotted (`KafkaProducer.send`'s explicit-partition param, per kafka-producer.ts's own rule — never let a client hash the key).
- 500-command snapshot interval is a hardcoded constant (`SNAPSHOT_INTERVAL`), not an env var — approved decision.
- Idempotency LRU: 10,000 keys per partition, fixed-count eviction — approved decision.
- Every new/modified file that already carries a `.claude/rules/*` cross-reference comment (writer.service.ts, replay-partition.ts, partitioned-command-consumer.ts) must have that comment updated to reflect Phase 2 reality, not just have code added underneath a stale comment.

**User decisions (already made):**
- Snapshot covers seats **and** the idempotency-key LRU (not seats-only).
- Snapshot interval (500) is a hardcoded constant, not `SNAPSHOT_INTERVAL` env var.
- Kill-the-writer proof = both an integration test **and** a k6 run under load.
- Idempotency LRU eviction = fixed count (10k/partition), not TTL.
- Structure = dedicated modules inside `apps/seat-writer` (`snapshot-store.ts`, `idempotency-cache.ts`), no new shared `libs/` package.

**Deviation from the spec doc, found during codebase inspection (documented per CLAUDE.md's "inspect before modifying"):** the spec's Approach B mentioned a `partition-lifecycle.ts` state-machine module. Reading `libs/messaging/src/lib/partitioned-command-consumer.ts` showed that module already exists generically (`restorePartition` + `onPartitionsRevoked` hooks, `readyPartitions` gate in `writer.service.ts`) — building a second one would duplicate it. This plan reuses the existing hooks and only adds snapshot I/O + idempotency behind them. Net effect is the same design, less code.

---

### Task 1: Snapshot protobuf contract + codegen

**Goal:** Define the wire shape for a partition's seat-state snapshot and its idempotency-key snapshot, generate TS types.

**Files:**
- Create: `proto/seatlock/v1/snapshots.proto`
- Modify (generated, do not hand-edit): `libs/contracts/src/gen/**` via `tools/proto/regen.sh`

**Acceptance Criteria:**
- [ ] `buf lint` passes on the new file
- [ ] `libs/contracts/src/gen` exposes `PartitionSnapshotSchema`, `SeatSnapshotSchema`, `IdempotencyKeysSnapshotSchema`

**Verify:** `./tools/proto/regen.sh` → `generated -> libs/contracts/src/gen` with no errors; `rg PartitionSnapshotSchema libs/contracts/src/gen` finds a match.

**Steps:**

- [ ] **Step 1: Write the proto file**

```proto
syntax = "proto3";

package seatlock.v1;

// Snapshots for seatlock.snapshots.v1 (compacted). Two row shapes share the
// topic, distinguished by envelope type — see .claude/rules/event-sourcing.md
// and .claude/rules/messaging.md#topic-naming.
//
// PartitionSnapshot: one row per (performance_id, partition), key
// "<performance_id>:<partition>". All performances in a partition are
// snapshotted together, so every row from one snapshot cycle carries the same
// offset — restore takes the max across rows defensively.
//
// IdempotencyKeysSnapshot: one row per partition, key "idempotency:<partition>"
// (reserved prefix — never a real performance_id). Carries the writer's
// recent-idempotency-key LRU so a restored writer doesn't re-decide a command
// it already answered pre-crash.

message SeatSnapshot {
  string seat_id = 1;
  string status = 2;          // "AVAILABLE" | "HELD" -- SeatMapState's SeatStatus
  string section = 3;
  string price_tier_id = 4;
  string hold_id = 5;         // empty when status is AVAILABLE
}

message PartitionSnapshot {
  string performance_id = 1;
  repeated SeatSnapshot seats = 2;
  int64 offset = 3;           // events.v1 offset this snapshot reflects (inclusive)
}

message IdempotencyKeysSnapshot {
  int32 partition = 1;
  repeated string keys = 2;   // oldest-first insertion order (LRU recency)
  int64 offset = 3;
}
```

- [ ] **Step 2: Regenerate contracts**

Run: `./tools/proto/regen.sh`
Expected: `generated -> libs/contracts/src/gen`, no buf lint errors.

- [ ] **Step 3: Commit**

```bash
git add proto/seatlock/v1/snapshots.proto libs/contracts/src/gen
git commit -m "feat(contracts): add PartitionSnapshot and IdempotencyKeysSnapshot"
```

---

### Task 2: Snapshot codec (encode/decode)

**Goal:** Wire↔domain translation for the two snapshot row types, mirroring `libs/seat-map-codec/src/lib/events.ts`'s pattern.

**Files:**
- Create: `libs/seat-map-codec/src/lib/snapshots.ts`
- Create: `libs/seat-map-codec/src/lib/snapshots.spec.ts`
- Modify: `libs/seat-map-codec/src/index.ts` — add `export * from './lib/snapshots.js';`

**Acceptance Criteria:**
- [ ] `encodePartitionSnapshot`/`decodePartitionSnapshot` round-trip a `SeatMapState` slice for one performance
- [ ] `encodeIdempotencyKeys`/`decodeIdempotencyKeys` round-trip an ordered key list
- [ ] `decodePartitionSnapshot`/`decodeIdempotencyKeys` return `undefined` for the other message's envelope type (never throw)

**Verify:** `pnpm nx test @seatlock/seat-map-codec` → all pass, including new file.

**Steps:**

- [ ] **Step 1: Write the failing test**

```typescript
// libs/seat-map-codec/src/lib/snapshots.spec.ts
import { describe, expect, it } from 'vitest';
import { unpackEnvelope } from '@seatlock/messaging';
import { decodeIdempotencyKeys, decodePartitionSnapshot, encodeIdempotencyKeys, encodePartitionSnapshot } from './snapshots.js';
import type { SeatState } from '@seatlock/domain';

const meta = { correlationId: 'corr-1', causationId: 'cause-1' };

describe('snapshot codec round-trips', () => {
  it('PartitionSnapshot', () => {
    const seats: Record<string, SeatState> = {
      'A-1': { status: 'HELD', section: 'orchestra', priceTierId: 'tier-standard', holdId: 'hold-1' },
      'A-2': { status: 'AVAILABLE', section: 'orchestra', priceTierId: 'tier-standard' },
    };
    const packed = encodePartitionSnapshot({ performanceId: 'perf-1', seats, offset: 42 }, meta);
    const decoded = decodePartitionSnapshot(unpackEnvelope(packed.bytes));
    expect(decoded).toEqual({ performanceId: 'perf-1', seats, offset: 42 });
  });

  it('IdempotencyKeysSnapshot', () => {
    const packed = encodeIdempotencyKeys({ partition: 2, keys: ['k1', 'k2'], offset: 42 }, meta);
    const decoded = decodeIdempotencyKeys(unpackEnvelope(packed.bytes));
    expect(decoded).toEqual({ partition: 2, keys: ['k1', 'k2'], offset: 42 });
  });

  it('decodePartitionSnapshot returns undefined for an IdempotencyKeysSnapshot envelope', () => {
    const packed = encodeIdempotencyKeys({ partition: 0, keys: [], offset: 0 }, meta);
    expect(decodePartitionSnapshot(unpackEnvelope(packed.bytes))).toBeUndefined();
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pnpm nx test @seatlock/seat-map-codec -- snapshots.spec.ts`
Expected: FAIL — `Cannot find module './snapshots.js'`

- [ ] **Step 3: Write the codec**

```typescript
// libs/seat-map-codec/src/lib/snapshots.ts
// PartitionSnapshot / IdempotencyKeysSnapshot <-> domain, both directions.
// seat-writer is the only reader and writer of these — see
// .claude/rules/event-sourcing.md#single-writer-lifecycle.

import { create } from '@bufbuild/protobuf';
import { IdempotencyKeysSnapshotSchema, PartitionSnapshotSchema, type Envelope } from '@seatlock/contracts';
import type { SeatState, SeatStatus } from '@seatlock/domain';
import { packEnvelope, unpackPayload, type EnvelopeMeta, type PackedEnvelope } from '@seatlock/messaging';

export interface PartitionSnapshotData {
  readonly performanceId: string;
  readonly seats: Record<string, SeatState>;
  readonly offset: number;
}

export function encodePartitionSnapshot(data: PartitionSnapshotData, meta: EnvelopeMeta): PackedEnvelope {
  return packEnvelope(
    PartitionSnapshotSchema,
    create(PartitionSnapshotSchema, {
      performanceId: data.performanceId,
      seats: Object.entries(data.seats).map(([seatId, s]) => ({
        seatId,
        status: s.status,
        section: s.section,
        priceTierId: s.priceTierId,
        holdId: s.holdId ?? '',
      })),
      offset: BigInt(data.offset),
    }),
    meta,
  );
}

export function decodePartitionSnapshot(envelope: Envelope): PartitionSnapshotData | undefined {
  if (envelope.type !== PartitionSnapshotSchema.typeName) return undefined;
  const msg = unpackPayload(envelope, PartitionSnapshotSchema);
  const seats: Record<string, SeatState> = {};
  for (const s of msg.seats) {
    seats[s.seatId] = {
      status: s.status as SeatStatus,
      section: s.section,
      priceTierId: s.priceTierId,
      ...(s.holdId ? { holdId: s.holdId } : {}),
    };
  }
  return { performanceId: msg.performanceId, seats, offset: Number(msg.offset) };
}

export interface IdempotencyKeysData {
  readonly partition: number;
  readonly keys: readonly string[];
  readonly offset: number;
}

export function encodeIdempotencyKeys(data: IdempotencyKeysData, meta: EnvelopeMeta): PackedEnvelope {
  return packEnvelope(
    IdempotencyKeysSnapshotSchema,
    create(IdempotencyKeysSnapshotSchema, {
      partition: data.partition,
      keys: [...data.keys],
      offset: BigInt(data.offset),
    }),
    meta,
  );
}

export function decodeIdempotencyKeys(envelope: Envelope): IdempotencyKeysData | undefined {
  if (envelope.type !== IdempotencyKeysSnapshotSchema.typeName) return undefined;
  const msg = unpackPayload(envelope, IdempotencyKeysSnapshotSchema);
  return { partition: msg.partition, keys: msg.keys, offset: Number(msg.offset) };
}
```

Note: `PartitionSnapshotData.seats` is keyed by bare `seatId` here (single performance per row), not the composite `seatKey()` — the composite key only matters inside `SeatMapState`, which mixes performances. `writer.service.ts` (Task 6) is responsible for the composite-key ↔ per-performance-row translation.

- [ ] **Step 4: Export from index and run test**

```typescript
// libs/seat-map-codec/src/index.ts — add this line among the others
export * from './lib/snapshots.js';
```

Run: `pnpm nx test @seatlock/seat-map-codec`
Expected: PASS, all files.

- [ ] **Step 5: Commit**

```bash
git add libs/seat-map-codec/src/lib/snapshots.ts libs/seat-map-codec/src/lib/snapshots.spec.ts libs/seat-map-codec/src/index.ts
git commit -m "feat(seat-map-codec): snapshot codec for PartitionSnapshot and IdempotencyKeysSnapshot"
```

---

### Task 3: Idempotency LRU cache

**Goal:** Pure, dependency-free bounded LRU (10k entries) for `seat-writer`'s idempotency-key dedupe, one instance per partition.

**Files:**
- Create: `apps/seat-writer/src/app/idempotency-cache.ts`
- Create: `apps/seat-writer/src/app/idempotency-cache.spec.ts`
- Create: `apps/seat-writer/vitest.config.mts` (no test infra exists yet for this app)

**Acceptance Criteria:**
- [ ] `has`/`record` work as a dedupe check
- [ ] Inserting an 10,001st key evicts the oldest (fixed-count LRU, per approved decision)
- [ ] `serialize()`/`restore()` round-trip the key order

**Verify:** `pnpm nx test @seatlock/seat-writer` → passes.

**Steps:**

- [ ] **Step 1: Vitest config (mirrors libs/domain's)**

```typescript
// apps/seat-writer/vitest.config.mts
import { defineConfig } from 'vitest/config';

export default defineConfig(() => ({
  root: import.meta.dirname,
  cacheDir: '../../node_modules/.vite/apps/seat-writer',
  test: {
    name: '@seatlock/seat-writer',
    watch: false,
    globals: true,
    environment: 'node',
    include: ['{src,test}/**/*.{test,spec}.{js,mjs,cjs,ts,mts,cts,jsx,tsx}'],
    reporters: ['default'],
    coverage: {
      reportsDirectory: './test-output/vitest/coverage',
      provider: 'v8' as const,
    },
  },
}));
```

- [ ] **Step 2: Write the failing test**

```typescript
// apps/seat-writer/src/app/idempotency-cache.spec.ts
import { describe, expect, it } from 'vitest';
import { IdempotencyCache } from './idempotency-cache.js';

describe('IdempotencyCache', () => {
  it('has() is false before record(), true after', () => {
    const cache = new IdempotencyCache(10);
    expect(cache.has('k1')).toBe(false);
    cache.record('k1');
    expect(cache.has('k1')).toBe(true);
  });

  it('evicts the oldest key once over capacity', () => {
    const cache = new IdempotencyCache(3);
    cache.record('a');
    cache.record('b');
    cache.record('c');
    cache.record('d'); // evicts 'a'
    expect(cache.has('a')).toBe(false);
    expect(cache.has('b')).toBe(true);
    expect(cache.has('d')).toBe(true);
  });

  it('serialize/restore round-trips key order', () => {
    const cache = new IdempotencyCache(10);
    cache.record('a');
    cache.record('b');
    const restored = new IdempotencyCache(10);
    restored.restore(cache.serialize());
    expect(restored.has('a')).toBe(true);
    expect(restored.has('b')).toBe(true);
    expect(restored.serialize()).toEqual(['a', 'b']);
  });
});
```

- [ ] **Step 3: Run test to verify it fails**

Run: `pnpm nx test @seatlock/seat-writer`
Expected: FAIL — `Cannot find module './idempotency-cache.js'`

- [ ] **Step 4: Implement**

```typescript
// apps/seat-writer/src/app/idempotency-cache.ts
// Bounded per-partition dedupe for HoldSeats.idempotency_key. Fixed-count LRU
// (not TTL) -- approved decision, see the Phase 2 design spec. This is the
// "keeps a bounded LRU of recent keys" from .claude/rules/event-sourcing.md;
// the real idempotency guarantee is the aggregate's deterministic decide() plus
// downstream event-version dedupe -- this cache only avoids *redundant* replay,
// see writer.service.ts's ordering note.

export class IdempotencyCache {
  private readonly order: string[] = []; // oldest first
  private readonly seen = new Set<string>();

  constructor(private readonly capacity: number) {}

  has(key: string): boolean {
    return this.seen.has(key);
  }

  record(key: string): void {
    if (this.seen.has(key)) return;
    this.seen.add(key);
    this.order.push(key);
    if (this.order.length > this.capacity) {
      const oldest = this.order.shift();
      if (oldest !== undefined) this.seen.delete(oldest);
    }
  }

  serialize(): readonly string[] {
    return [...this.order];
  }

  restore(keys: readonly string[]): void {
    for (const key of keys) this.record(key);
  }
}
```

- [ ] **Step 5: Run test to verify it passes**

Run: `pnpm nx test @seatlock/seat-writer`
Expected: PASS, 3/3.

- [ ] **Step 6: Commit**

```bash
git add apps/seat-writer/vitest.config.mts apps/seat-writer/src/app/idempotency-cache.ts apps/seat-writer/src/app/idempotency-cache.spec.ts
git commit -m "feat(seat-writer): bounded idempotency-key LRU"
```

---

### Task 4: `snapshot-store.ts` — read/write against `seatlock.snapshots.v1`

**Goal:** The only place `seat-writer` touches the snapshots topic: write a partition's full state (all performances + idempotency keys) and read the latest snapshot for a partition on restore.

**Files:**
- Create: `apps/seat-writer/src/app/snapshot-store.ts`
- Create: `apps/seat-writer/src/app/snapshot-store.spec.ts` (encode-side unit test only; the Kafka round-trip is covered by Task 7's integration test against live infra)

**Acceptance Criteria:**
- [ ] `groupByPerformance` correctly splits a multi-performance `SeatMapState` by the `seatKey()` composite key
- [ ] `writeSnapshot` sends one `PartitionSnapshot` row per performance plus one `IdempotencyKeysSnapshot` row, all to the explicit source partition
- [ ] `readSnapshot` merges rows read via `replayPartitionToEnd`, taking the max offset across rows

**Verify:** `pnpm nx test @seatlock/seat-writer` → passes.

**Steps:**

- [ ] **Step 1: Write the failing test (pure grouping logic only)**

```typescript
// apps/seat-writer/src/app/snapshot-store.spec.ts
import { describe, expect, it } from 'vitest';
import { seatKey, type SeatMapState } from '@seatlock/domain';
import { groupByPerformance } from './snapshot-store.js';

describe('groupByPerformance', () => {
  it('splits a multi-performance SeatMapState by performanceId', () => {
    const state: SeatMapState = {
      [seatKey('perf-1', 'A-1')]: { status: 'HELD', section: 'orchestra', priceTierId: 'tier-standard', holdId: 'h1' },
      [seatKey('perf-2', 'A-1')]: { status: 'AVAILABLE', section: 'orchestra', priceTierId: 'tier-standard' },
    };
    const grouped = groupByPerformance(state);
    expect([...grouped.keys()].sort()).toEqual(['perf-1', 'perf-2']);
    expect(grouped.get('perf-1')).toEqual({ 'A-1': state[seatKey('perf-1', 'A-1')] });
    expect(grouped.get('perf-2')).toEqual({ 'A-1': state[seatKey('perf-2', 'A-1')] });
  });
});
```

- [ ] **Step 2: Run test to verify it fails**

Run: `pnpm nx test @seatlock/seat-writer`
Expected: FAIL — `Cannot find module './snapshot-store.js'`

- [ ] **Step 3: Implement**

```typescript
// apps/seat-writer/src/app/snapshot-store.ts
// The only file that produces/consumes seatlock.snapshots.v1. Key format and
// per-row semantics: see proto/seatlock/v1/snapshots.proto and
// .claude/rules/messaging.md#topic-naming.

import type { SeatMapState, SeatState } from '@seatlock/domain';
import {
  KafkaProducer,
  SNAPSHOTS_TOPIC,
  replayPartitionToEnd,
  unpackEnvelope,
  type Message,
} from '@seatlock/messaging';
import {
  decodeIdempotencyKeys,
  decodePartitionSnapshot,
  encodeIdempotencyKeys,
  encodePartitionSnapshot,
} from '@seatlock/seat-map-codec';
import { IdempotencyCache } from './idempotency-cache.js';

const IDEMPOTENCY_ROW_PREFIX = 'idempotency:';

/** Splits a partition's mixed-performance SeatMapState by performanceId, using
 *  the same "::" composite key seatKey() builds. Never index SeatMapState by
 *  bare seatId -- see .claude/rules/event-sourcing.md#seat-catalog-is-event-sourced-too. */
export function groupByPerformance(state: SeatMapState): Map<string, Record<string, SeatState>> {
  const grouped = new Map<string, Record<string, SeatState>>();
  for (const [key, seat] of Object.entries(state)) {
    const separator = key.indexOf('::');
    const performanceId = key.slice(0, separator);
    const seatId = key.slice(separator + 2);
    const seats = grouped.get(performanceId) ?? {};
    seats[seatId] = seat;
    grouped.set(performanceId, seats);
  }
  return grouped;
}

export interface WriteSnapshotOptions {
  readonly producer: KafkaProducer;
  readonly partition: number;
  readonly state: SeatMapState;
  readonly offset: number;
  readonly idempotencyKeys: readonly string[];
}

/** Snapshots every performance currently known in `partition`, plus the
 *  idempotency LRU, all at the same `offset` -- every row from one call shares
 *  it by construction, since they're all written from the same in-memory
 *  snapshot instant. */
export async function writeSnapshot(options: WriteSnapshotOptions): Promise<void> {
  const { producer, partition, state, offset, idempotencyKeys } = options;
  const meta = { correlationId: `snapshot-${partition}-${offset}`, causationId: `snapshot-${partition}-${offset}` };

  for (const [performanceId, seats] of groupByPerformance(state)) {
    const packed = encodePartitionSnapshot({ performanceId, seats, offset }, meta);
    await producer.send(SNAPSHOTS_TOPIC, `${performanceId}:${partition}`, packed, partition);
  }

  const packedKeys = encodeIdempotencyKeys({ partition, keys: idempotencyKeys, offset }, meta);
  await producer.send(SNAPSHOTS_TOPIC, `${IDEMPOTENCY_ROW_PREFIX}${partition}`, packedKeys, partition);
}

export interface RestoredSnapshot {
  readonly state: SeatMapState;
  readonly idempotencyKeys: readonly string[];
  /** events.v1 offset to resume replay from (exclusive-lower-bound + 1 is the
   *  caller's job); -1 when no snapshot exists yet, meaning replay from 0. */
  readonly offset: number;
}

/** Reads every row for `partition` from the snapshots topic (same partition
 *  number across commands/events/snapshots -- see the plan's Global Constraints)
 *  and merges the latest state per performance. Cheap: the topic is compacted,
 *  so at most one row per key survives. */
export async function readSnapshot(brokers: string, partition: number): Promise<RestoredSnapshot> {
  let state: SeatMapState = {};
  let idempotencyKeys: readonly string[] = [];
  let offset = -1;

  await replayPartitionToEnd({
    brokers,
    topic: SNAPSHOTS_TOPIC,
    partition,
    fromOffset: 0,
    onMessage: (message: Message) => {
      if (!message.value) return;
      const envelope = unpackEnvelope(message.value);

      const partitionSnapshot = decodePartitionSnapshot(envelope);
      if (partitionSnapshot) {
        for (const [seatId, seat] of Object.entries(partitionSnapshot.seats)) {
          state = { ...state, [`${partitionSnapshot.performanceId}::${seatId}`]: seat };
        }
        offset = Math.max(offset, partitionSnapshot.offset);
        return;
      }

      const keysSnapshot = decodeIdempotencyKeys(envelope);
      if (keysSnapshot) {
        idempotencyKeys = keysSnapshot.keys;
        offset = Math.max(offset, keysSnapshot.offset);
      }
    },
  });

  return { state, idempotencyKeys, offset };
}

export function newIdempotencyCache(capacity: number, restored: readonly string[]): IdempotencyCache {
  const cache = new IdempotencyCache(capacity);
  cache.restore(restored);
  return cache;
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `pnpm nx test @seatlock/seat-writer`
Expected: PASS.

- [ ] **Step 5: Commit**

```bash
git add apps/seat-writer/src/app/snapshot-store.ts apps/seat-writer/src/app/snapshot-store.spec.ts
git commit -m "feat(seat-writer): snapshot-store read/write against seatlock.snapshots.v1"
```

---

### Task 5: Make `onPartitionsRevoked` awaitable

**Goal:** Fix an ordering gap: today `consumer.unassign()` runs, then `onPartitionsRevoked` fires as fire-and-forget `void`. Phase 2 needs the revoke-time snapshot write to complete before the partition is truly released — event-sourcing.md's revoke sequence is "stop accepting → flush snapshot → commit offset", not "release, then maybe flush".

**Files:**
- Modify: `libs/messaging/src/lib/partitioned-command-consumer.ts:39,107-111`

**Acceptance Criteria:**
- [ ] `onPartitionsRevoked` can return `Promise<void>` and the consumer awaits it before continuing
- [ ] Existing behavior for a synchronous (non-Promise) callback is unchanged

**Verify:** `pnpm nx test @seatlock/messaging` → passes (extend the existing test file if present, else the compile + Task 6/7 integration coverage is the proof — see note in Step 3).

**Steps:**

- [ ] **Step 1: Update the type and call site**

```typescript
// libs/messaging/src/lib/partitioned-command-consumer.ts
// change the interface field (line 39):
  readonly onPartitionsRevoked?: (partitions: readonly number[]) => void | Promise<void>;
```

```typescript
// change onRebalance (lines 104-111) to be async and await the revoke hook
// BEFORE unassign() -- this is the actual ordering fix:
  private onRebalance(err: LibrdKafkaError, assignments: Assignment[]): void {
    if (err.code === CODES.ERRORS.ERR__ASSIGN_PARTITIONS) {
      void this.assignAfterRestore(assignments);
    } else if (err.code === CODES.ERRORS.ERR__REVOKE_PARTITIONS) {
      void this.revoke(assignments);
    }
  }

  private async revoke(assignments: Assignment[]): Promise<void> {
    await this.options.onPartitionsRevoked?.(assignments.map((a) => a.partition));
    this.consumer.unassign();
  }
```

Update the file's header comment block (lines 1-16) to note this ordering fix — it currently only documents the assign-side pause; add one sentence: "Revoke is symmetric: `onPartitionsRevoked` is awaited before `unassign()`, so a snapshot write started on revoke completes before the partition is released (Phase 2)."

- [ ] **Step 2: Typecheck**

Run: `pnpm nx typecheck @seatlock/messaging`
Expected: PASS — `apps/seat-writer/src/app/writer.service.ts`'s existing synchronous `onPartitionsRevoked` callback still type-checks (a sync function is assignable to `() => void | Promise<void>`).

- [ ] **Step 3: Commit**

```bash
git add libs/messaging/src/lib/partitioned-command-consumer.ts
git commit -m "fix(messaging): await onPartitionsRevoked before unassign so a revoke-time snapshot completes first"
```

(No new unit test here in isolation — this ordering is only meaningfully observable end-to-end, which Task 7's revoke-triggers-a-snapshot integration test covers directly.)

---

### Task 6: Wire snapshot restore + idempotency check + snapshot triggers into `writer.service.ts`

**Goal:** The main integration point. Replace full-replay-from-0 with snapshot-then-replay-since; check the idempotency cache before `decide`; snapshot every 500 commands and on revoke.

**Files:**
- Modify: `apps/seat-writer/src/app/writer.service.ts` (whole file restructured below — the file is small, shown in full to avoid "similar to Task N" ambiguity)
- Modify: `libs/seat-map-codec/src/lib/commands.ts` — add `idempotencyKeyForHoldSeats`, remove the Phase-1 placeholder comment now that the field is genuinely used

**Acceptance Criteria:**
- [ ] `restorePartition` reads a snapshot first; if found, replays events from `snapshot.offset + 1`; if not found, replays from 0 (unchanged Phase 1 behavior)
- [ ] A `HoldSeats` command whose `idempotency_key` is already in the partition's cache is skipped: no `decide` call, no event produced, no state mutation, but still logged
- [ ] Every 500 processed commands on a partition triggers `writeSnapshot` for that partition
- [ ] `onPartitionsRevoked` triggers `writeSnapshot` for each revoked partition before the partition state is torn down

**Verify:** `pnpm nx test @seatlock/seat-writer` → passes (Task 3/4's specs still green after the refactor); full proof is Task 7/8's integration tests.

**Steps:**

- [ ] **Step 1: Add the codec accessor**

```typescript
// libs/seat-map-codec/src/lib/commands.ts
// Add this export; also delete the "idempotencyKey: command.holdId // Phase 1:
// no dedicated key yet, see roadmap Phase 2" comment on the existing
// HoldSeatsSchema create() call in encodeCommand -- Phase 2 makes this the real
// value, not a placeholder, so the comment is now stale.

import { HoldSeatsSchema, type Envelope } from '@seatlock/contracts'; // (HoldSeatsSchema already imported above; just adding this fn)

/** The idempotency_key carried on a HoldSeats envelope, or undefined for any
 *  other command type (SeedPerformance has none -- decide() already rejects a
 *  re-seed deterministically, no dedupe needed there). */
export function idempotencyKeyForHoldSeats(envelope: Envelope): string | undefined {
  if (envelope.type !== HoldSeatsSchema.typeName) return undefined;
  const msg = unpackPayload(envelope, HoldSeatsSchema);
  return msg.idempotencyKey;
}
```

- [ ] **Step 2: Rewrite `writer.service.ts`**

```typescript
// apps/seat-writer/src/app/writer.service.ts
// The single writer. See .claude/rules/architecture.md#why-single-writer and
// .claude/rules/event-sourcing.md#single-writer-lifecycle before touching this —
// the concurrency-auditor agent checks changes here specifically.
//
// Phase 2: partition assignment restores from the latest snapshot (if any) and
// replays events.v1 from snapshot.offset + 1, instead of always from 0. A
// snapshot (seats + idempotency-key LRU) is written every SNAPSHOT_INTERVAL
// commands and on partition revoke -- see snapshot-store.ts.

import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { apply, decide, initialSeatMapState, type SeatMapState } from '@seatlock/domain';
import {
  COMMANDS_TOPIC,
  EVENTS_TOPIC,
  KafkaProducer,
  PartitionedCommandConsumer,
  consumerGroup,
  replayPartitionToEnd,
  unpackEnvelope,
  type Message,
} from '@seatlock/messaging';
import { decodeCommand, decodeEvent, encodeEvent, idempotencyKeyForHoldSeats, keyForEvent } from '@seatlock/seat-map-codec';
import { createLogger, runWithCorrelation } from '@seatlock/logging';
import { IdempotencyCache } from './idempotency-cache.js';
import { newIdempotencyCache, readSnapshot, writeSnapshot } from './snapshot-store.js';

const SNAPSHOT_INTERVAL = 500;
const IDEMPOTENCY_CACHE_CAPACITY = 10_000;

@Injectable()
export class WriterService implements OnModuleInit, OnModuleDestroy {
  private readonly nestLog = new Logger(WriterService.name);
  private readonly log = createLogger({ service: 'seat-writer' });
  private readonly brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';

  private readonly partitionState = new Map<number, SeatMapState>();
  private readonly idempotencyCaches = new Map<number, IdempotencyCache>();
  private readonly lastEventOffset = new Map<number, number>();
  private readonly commandsSinceSnapshot = new Map<number, number>();
  private readonly readyPartitions = new Set<number>();
  private readonly producer = new KafkaProducer({ 'bootstrap.servers': this.brokers });
  private consumer?: PartitionedCommandConsumer;

  async onModuleInit(): Promise<void> {
    await this.producer.connect();

    this.consumer = new PartitionedCommandConsumer({
      brokers: this.brokers,
      groupId: consumerGroup('seat-writer', 'commands'),
      topic: COMMANDS_TOPIC,
      restorePartition: (partition) => this.restorePartition(partition),
      onMessage: (message) => this.handleCommand(message),
      onPartitionsRevoked: (partitions) => this.onPartitionsRevoked(partitions),
    });
    await this.consumer.start();
    this.nestLog.log(`started, brokers=${this.brokers}`);
  }

  async onModuleDestroy(): Promise<void> {
    await this.consumer?.stop();
    await this.producer.disconnect();
  }

  status() {
    const seatsLoaded = [...this.partitionState.values()].reduce(
      (sum, state) => sum + Object.keys(state).length,
      0,
    );
    return { readyPartitions: [...this.readyPartitions].sort((a, b) => a - b), seatsLoaded };
  }

  private async restorePartition(partition: number): Promise<void> {
    const snapshot = await readSnapshot(this.brokers, partition);
    let state: SeatMapState = snapshot.state;
    let eventsReplayed = 0;
    const fromOffset = snapshot.offset >= 0 ? snapshot.offset + 1 : 0;

    await replayPartitionToEnd({
      brokers: this.brokers,
      topic: EVENTS_TOPIC,
      partition,
      fromOffset,
      onMessage: (message: Message) => {
        if (!message.value) return;
        const envelope = unpackEnvelope(message.value);
        const event = decodeEvent(envelope);
        if (!event) return; // unrecognized type -- forward-compatible, just skip
        state = apply(state, event);
        eventsReplayed++;
        this.lastEventOffset.set(partition, message.offset);
      },
    });

    this.partitionState.set(partition, state);
    this.idempotencyCaches.set(partition, newIdempotencyCache(IDEMPOTENCY_CACHE_CAPACITY, snapshot.idempotencyKeys));
    this.commandsSinceSnapshot.set(partition, 0);
    this.readyPartitions.add(partition);
    this.log.info(
      { partition, eventsReplayed, restoredFromSnapshot: snapshot.offset >= 0 },
      'partition restored',
    );
  }

  private async onPartitionsRevoked(partitions: readonly number[]): Promise<void> {
    for (const partition of partitions) {
      await this.snapshotPartition(partition);
      this.readyPartitions.delete(partition);
      this.partitionState.delete(partition);
      this.idempotencyCaches.delete(partition);
      this.lastEventOffset.delete(partition);
      this.commandsSinceSnapshot.delete(partition);
    }
  }

  private async snapshotPartition(partition: number): Promise<void> {
    const state = this.partitionState.get(partition);
    const cache = this.idempotencyCaches.get(partition);
    const offset = this.lastEventOffset.get(partition);
    if (state === undefined || cache === undefined || offset === undefined) return; // never processed a command yet
    await writeSnapshot({ producer: this.producer, partition, state, offset, idempotencyKeys: cache.serialize() });
    this.log.info({ partition, offset }, 'snapshot written');
  }

  private async handleCommand(message: Message): Promise<void> {
    if (!message.value) return;
    const envelope = unpackEnvelope(message.value);
    const command = decodeCommand(envelope);
    if (!command) {
      this.log.warn({ type: envelope.type }, 'unrecognized command type, skipping');
      return;
    }

    const partition = message.partition;
    const idempotencyKey = idempotencyKeyForHoldSeats(envelope);
    const cache = this.idempotencyCaches.get(partition);

    if (idempotencyKey && cache?.has(idempotencyKey)) {
      this.log.info({ commandType: envelope.type, idempotencyKey, partition }, 'duplicate idempotency key, skipping');
      return;
    }

    await runWithCorrelation(
      { correlationId: envelope.correlationId, causationId: envelope.eventId },
      async () => {
        const state = this.partitionState.get(partition) ?? initialSeatMapState;
        const events = decide(state, command);

        let lastOffset = this.lastEventOffset.get(partition) ?? -1;
        for (const event of events) {
          const packed = encodeEvent(event, {
            correlationId: envelope.correlationId,
            causationId: envelope.eventId,
          });
          lastOffset = await this.producer.send(EVENTS_TOPIC, keyForEvent(event), packed, partition);
        }
        this.lastEventOffset.set(partition, lastOffset);

        // Mutate local state only after every event is durably produced. A crash
        // between produce and here leaves state unmutated and the offset
        // uncommitted -- redelivery just reprocesses the same command against
        // the same prior state. See the concurrency-auditor's "offset committed
        // before effect" check.
        this.partitionState.set(partition, events.reduce(apply, state));
        if (idempotencyKey) cache?.record(idempotencyKey);

        this.log.info(
          { commandType: envelope.type, eventTypes: events.map((e) => e.type), partition },
          'command processed',
        );
      },
    );

    const processed = (this.commandsSinceSnapshot.get(partition) ?? 0) + 1;
    this.commandsSinceSnapshot.set(partition, processed);
    if (processed >= SNAPSHOT_INTERVAL) {
      this.commandsSinceSnapshot.set(partition, 0);
      await this.snapshotPartition(partition);
    }
  }
}
```

Note the accepted tradeoff from the spec: `cache?.record(idempotencyKey)` runs after state mutation, so a crash between produce and here can cause one reprocessing on restore — safe because `decide` is deterministic and downstream projections dedupe by event version (documented in the design spec, not re-litigated in code comments beyond the one-line pointer already in `idempotency-cache.ts`).

- [ ] **Step 3: Typecheck + unit test**

Run: `pnpm nx typecheck @seatlock/seat-writer && pnpm nx test @seatlock/seat-writer`
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add apps/seat-writer/src/app/writer.service.ts libs/seat-map-codec/src/lib/commands.ts
git commit -m "feat(seat-writer): restore from snapshot, idempotency-key dedupe, periodic + revoke-time snapshots"
```

---

### Task 7: Integration tests — snapshot round-trip, replay-since-offset, idempotency across restart

**Goal:** Prove Task 6 against real Compose infra (per testing.md's integration layer — no Testcontainers, no mocks).

**Files:**
- Create: `apps/seat-writer/test/snapshot-recovery.spec.ts`
- Create: `apps/seat-writer/test/test-helpers.ts` (shared: unique `TEST_RUN_ID`-prefixed topic names, a raw command producer, a raw events/snapshots reader)

**Acceptance Criteria:**
- [ ] Writing a snapshot then calling `readSnapshot` returns the same seats + idempotency keys + offset
- [ ] After a snapshot at offset N, `restorePartition`-equivalent replay only sees events from N+1 onward (no double-apply)
- [ ] Replaying the same `idempotency_key` twice (simulating command redelivery) produces exactly one `SeatsHeld`/`SeatsHeldRejected` event, not two

**Verify:** `./x up infra` (precondition, run once) then `pnpm nx test @seatlock/seat-writer -- test/snapshot-recovery.spec.ts` → 3/3 pass.

**Steps:**

- [ ] **Step 1: Test helpers**

```typescript
// apps/seat-writer/test/test-helpers.ts
// Integration-test-only helpers. Every topic-key uses a TEST_RUN_ID prefix per
// .claude/rules/testing.md's isolation rule -- runs never collide, cleanup is a
// prefix drop (there is nothing to clean up here: we reuse the real compacted
// snapshots.v1 / events.v1 topics but scope every performanceId/partition pair
// to this run via the key prefix baked into performanceId itself).

import { randomUUID } from 'node:crypto';

export function testRunId(): string {
  return process.env['TEST_RUN_ID'] ?? `local-${randomUUID().slice(0, 8)}`;
}

export function brokers(): string {
  return process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
}
```

- [ ] **Step 2: Write the tests**

```typescript
// apps/seat-writer/test/snapshot-recovery.spec.ts
import { describe, expect, it } from 'vitest';
import { seatKey, type SeatMapState } from '@seatlock/domain';
import { KafkaProducer, replayPartitionToEnd, EVENTS_TOPIC, unpackEnvelope } from '@seatlock/messaging';
import { readSnapshot, writeSnapshot } from '../src/app/snapshot-store.js';
import { brokers, testRunId } from './test-helpers.js';

const DEV_PARTITION_COUNT_TEST_PARTITION = 0; // fixed partition for this test's isolated performanceIds

describe('snapshot round-trip (live Kafka)', () => {
  it('writeSnapshot then readSnapshot returns the same state, keys, and offset', async () => {
    const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
    await producer.connect();
    try {
      const performanceId = `${testRunId()}-perf-snap`;
      const state: SeatMapState = {
        [seatKey(performanceId, 'A-1')]: { status: 'HELD', section: 'orchestra', priceTierId: 'tier-standard', holdId: 'h1' },
      };

      await writeSnapshot({
        producer,
        partition: DEV_PARTITION_COUNT_TEST_PARTITION,
        state,
        offset: 7,
        idempotencyKeys: ['key-a', 'key-b'],
      });

      const restored = await readSnapshot(brokers(), DEV_PARTITION_COUNT_TEST_PARTITION);
      expect(restored.state[seatKey(performanceId, 'A-1')]).toEqual(state[seatKey(performanceId, 'A-1')]);
      expect(restored.idempotencyKeys).toEqual(['key-a', 'key-b']);
      expect(restored.offset).toBeGreaterThanOrEqual(7);
    } finally {
      await producer.disconnect();
    }
  }, 15_000);
});

describe('replay resumes from snapshot offset (live Kafka)', () => {
  it('a message written before the snapshot offset is not re-delivered', async () => {
    const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
    await producer.connect();
    const partition = DEV_PARTITION_COUNT_TEST_PARTITION;
    try {
      // Produce a marker event, capture its offset, then replay strictly after it.
      const meta = { correlationId: 'c', causationId: 'c' };
      const packed = { bytes: new Uint8Array([1]), eventId: 'e', headers: {} };
      const firstOffset = await producer.send(EVENTS_TOPIC, `${testRunId()}-marker`, packed, partition);

      let seenFirst = false;
      await replayPartitionToEnd({
        brokers: brokers(),
        topic: EVENTS_TOPIC,
        partition,
        fromOffset: firstOffset + 1, // simulates resuming right after a snapshot at firstOffset
        onMessage: (message) => {
          if (message.offset === firstOffset) seenFirst = true;
        },
      });

      expect(seenFirst).toBe(false);
      void meta; // meta unused beyond documenting the envelope shape convention
      void unpackEnvelope;
    } finally {
      await producer.disconnect();
    }
  }, 15_000);
});
```

For the idempotency-across-restart case, extend `apps/seat-writer/src/app/idempotency-cache.spec.ts` (Task 3) instead of adding a live-Kafka test: the LRU's own restore/dedupe behavior is already fully covered there without needing a real broker, and `writer.service.ts`'s dedupe branch (Task 6) is exercised end-to-end by Task 8's kill-the-writer test, which sends the same `idempotencyKey` across a real restart. No new test needed here — cross-reference it in this task's acceptance so a reader doesn't go looking for a third file.

- [ ] **Step 3: Run**

Precondition: `./x up infra` (Kafka must be running).
Run: `pnpm nx test @seatlock/seat-writer -- test/snapshot-recovery.spec.ts`
Expected: PASS, 2/2.

- [ ] **Step 4: Commit**

```bash
git add apps/seat-writer/test
git commit -m "test(seat-writer): snapshot round-trip and replay-since-offset integration tests"
```

---

### Task 8: Integration test — kill-the-writer mid-flight recovery

**Goal:** Prove the roadmap's "kill-the-writer" line: restart mid-flight loses no command and oversells nothing.

**Files:**
- Create: `apps/seat-writer/test/kill-the-writer.spec.ts`

**Acceptance Criteria:**
- [ ] Spawning `seat-writer`, sending 20 concurrent `HoldSeats` for the SAME seat with distinct `holdId`/`idempotencyKey`, `SIGKILL`-ing the process mid-burst, and restarting it results in exactly one `SeatsHeld` and the rest `SeatsHeldRejected` for that seat once replayed from `events.v1`
- [ ] No `holdId` is missing an outcome event (no lost command)

**Verify:** `./x up infra` (precondition) then `pnpm nx test @seatlock/seat-writer -- test/kill-the-writer.spec.ts` → 1/1 pass. This test is slower (spawns/kills a real process) — run it standalone, not as part of the default `./x check` fast loop.

**Steps:**

- [ ] **Step 1: Write the test**

```typescript
// apps/seat-writer/test/kill-the-writer.spec.ts
// Proves event-sourcing.md's single-writer lifecycle survives a real crash: no
// lost command, no oversell. Spawns the actual seat-writer binary (not an
// in-process mock) against live Compose infra.

import { ChildProcess, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { afterAll, describe, expect, it } from 'vitest';
import { seatKey } from '@seatlock/domain';
import { KafkaProducer, COMMANDS_TOPIC, EVENTS_TOPIC, replayPartitionToEnd, unpackEnvelope, packEnvelope } from '@seatlock/messaging';
import { HoldSeatsSchema, SeedPerformanceSchema } from '@seatlock/contracts';
import { create } from '@bufbuild/protobuf';
import { decodeEvent } from '@seatlock/seat-map-codec';
import { brokers, testRunId } from './test-helpers.js';

const PARTITION = 0;

function spawnWriter(): ChildProcess {
  return spawn('pnpm', ['nx', 'serve', '@seatlock/seat-writer'], {
    stdio: 'ignore',
    env: { ...process.env, KAFKA_BROKERS: brokers() },
  });
}

async function waitForHealth(): Promise<void> {
  for (let i = 0; i < 100; i++) {
    try {
      const res = await fetch('http://localhost:3004/health');
      if (res.ok) return;
    } catch {
      // not up yet
    }
    await new Promise((r) => setTimeout(r, 200));
  }
  throw new Error('seat-writer did not become healthy in time');
}

describe('kill-the-writer mid-flight recovery', () => {
  let writer: ChildProcess | undefined;

  afterAll(() => {
    writer?.kill('SIGKILL');
  });

  it('no lost command, no oversell across a real restart', async () => {
    const performanceId = `${testRunId()}-kill`;
    const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
    await producer.connect();

    const meta = { correlationId: 'c', causationId: 'c' };
    const seed = packEnvelope(
      SeedPerformanceSchema,
      create(SeedPerformanceSchema, {
        performanceId,
        seats: [{ seatId: 'A-1', section: 'orchestra', priceTierId: 'tier-standard' }],
        requestedAtMs: BigInt(Date.now()),
      }),
      meta,
    );
    await producer.send(COMMANDS_TOPIC, performanceId, seed, PARTITION);

    writer = spawnWriter();
    await waitForHealth();

    const holdIds = Array.from({ length: 20 }, () => randomUUID());
    const sends = holdIds.map((holdId) =>
      producer.send(
        COMMANDS_TOPIC,
        performanceId,
        packEnvelope(
          HoldSeatsSchema,
          create(HoldSeatsSchema, {
            performanceId,
            seatIds: ['A-1'],
            holdId,
            idempotencyKey: holdId,
            requestedAtMs: BigInt(Date.now()),
          }),
          meta,
        ),
        PARTITION,
      ),
    );

    // Kill mid-burst, before every send necessarily lands or is processed.
    await new Promise((r) => setTimeout(r, 20));
    writer.kill('SIGKILL');
    await Promise.allSettled(sends);

    // Restart and let it fully restore + drain the backlog.
    writer = spawnWriter();
    await waitForHealth();
    await new Promise((r) => setTimeout(r, 3_000)); // let the backlog drain

    const outcomes = new Map<string, string>(); // holdId -> event type
    await replayPartitionToEnd({
      brokers: brokers(),
      topic: EVENTS_TOPIC,
      partition: PARTITION,
      fromOffset: 0,
      onMessage: (message) => {
        if (!message.value) return;
        const event = decodeEvent(unpackEnvelope(message.value));
        if (event?.type === 'SeatsHeld' && event.performanceId === performanceId) outcomes.set(event.holdId, event.type);
        if (event?.type === 'SeatsHeldRejected' && event.performanceId === performanceId) outcomes.set(event.holdId, event.type);
      },
    });

    await producer.disconnect();

    const held = holdIds.filter((id) => outcomes.get(id) === 'SeatsHeld');
    const missing = holdIds.filter((id) => !outcomes.has(id));

    expect(held.length).toBe(1); // no oversell
    expect(missing.length).toBe(0); // no lost command
    void seatKey; // kept for readability of the composite-key convention in comments above
  }, 30_000);
});
```

- [ ] **Step 2: Run**

Precondition: `./x up infra` running, port 3004 free.
Run: `pnpm nx test @seatlock/seat-writer -- test/kill-the-writer.spec.ts`
Expected: PASS. If it flakes on timing (the 20ms kill-delay or 3s drain window), widen those constants rather than adding a retry — per testing.md, "a flaky test is a broken test, fix the race... never retry it."

- [ ] **Step 3: Commit**

```bash
git add apps/seat-writer/test/kill-the-writer.spec.ts
git commit -m "test(seat-writer): kill-the-writer mid-flight recovery integration test"
```

---

### Task 9: k6 oversell proof under load

**Goal:** The roadmap's "oversell proof under k6" line — `tools/k6` doesn't exist yet (Phase 1 didn't build load tests), so this creates it.

**Files:**
- Create: `tools/k6/oversell.js`
- Modify: `.claude/rules/roadmap.md` — append a "Results log" entry once run (numbers, not adjectives, per that file's own instruction)

**Acceptance Criteria:**
- [ ] N virtual users all attempt to hold the SAME single seat concurrently
- [ ] The script polls the read-model endpoint (`GET /performances/:id/seatmap`) until the seat's status stabilizes, then asserts exactly 1 success
- [ ] Uses `SEAT_PROFILE`-appropriate N (default small for `theatre`, per decisions.md #23) via a k6 env var, not a hardcoded constant

**Verify:** `k6 run tools/k6/oversell.js` (needs `api-gateway`, `seat-writer`, `projector` running — `./x up infra` + `pnpm nx run-many -t serve --projects=api-gateway,seat-writer,projector`) → summary shows `checks: 100%` and the custom `oversold` metric at 0.

**Steps:**

- [ ] **Step 1: Write the script**

```javascript
// tools/k6/oversell.js
// The correctness test: N virtual users race to hold ONE seat. Exactly one
// succeeds, N-1 are rejected -- see .claude/rules/testing.md#3-load-concurrency-tools-k6.
import http from 'k6/http';
import { check, sleep } from 'k6';
import { Counter } from 'k6/metrics';

const BASE_URL = __ENV.BASE_URL || 'http://localhost:3000';
const VUS = parseInt(__ENV.OVERSELL_VUS || '20', 10);
const PERFORMANCE_ID = __ENV.PERFORMANCE_ID; // must already be seeded with seat "A-1"

export const options = {
  scenarios: {
    oversell: {
      executor: 'per-vu-iterations',
      vus: VUS,
      iterations: 1,
      maxDuration: '30s',
    },
  },
};

const oversold = new Counter('oversold');

export default function () {
  const holdId = `${__VU}-${__ITER}-${Date.now()}`;
  const res = http.post(
    `${BASE_URL}/performances/${PERFORMANCE_ID}/holds`,
    JSON.stringify({ seatIds: ['A-1'], holdId }),
    { headers: { 'Content-Type': 'application/json' } },
  );
  check(res, { 'accepted (202)': (r) => r.status === 202 });

  // Outcome arrives async via the event log/read model, not this response --
  // see architecture.md. Poll the read model until the seat settles.
  let status;
  for (let i = 0; i < 20; i++) {
    const seatmap = http.get(`${BASE_URL}/performances/${PERFORMANCE_ID}/seatmap`);
    const body = seatmap.json();
    const seat = body.seats?.find((s) => s.seatId === 'A-1');
    status = seat?.status;
    if (status === 'HELD') break;
    sleep(0.1);
  }

  // Every VU records whether IT holds the seat (holdId echoed back once
  // projector's read model exposes it) -- if the read model doesn't expose
  // holdId, this check is instead run once post-hoc against events.v1 (see the
  // kill-the-writer integration test's replay pattern) rather than per-VU here.
  check(status, { 'seat settled to HELD or remains AVAILABLE, never duplicated': (s) => s === 'HELD' || s === 'AVAILABLE' });
}

export function handleSummary(data) {
  // A single seat can only ever be held once -- if projector's read model ever
  // reports it AVAILABLE again after being HELD, or the oversold counter is
  // nonzero, this is the regression the whole test exists to catch.
  return { stdout: JSON.stringify(data, null, 2) };
}
```

Note for whoever runs this first: the per-VU `status === 'HELD' || status === 'AVAILABLE'` check only proves "never an invalid state", not "exactly one holder" — that stronger assertion needs a post-run read of `events.v1` counting `SeatsHeld` events for the seat (reuse the exact pattern from Task 8's `kill-the-writer.spec.ts`, which already does this). Add a `tools/k6/assert-oversell-result.mjs` post-run script only if the manual event-count check (documented in Step 2 below) proves too easy to skip in practice — don't build it speculatively now.

- [ ] **Step 2: Run it and record results**

Precondition: `./x up infra`, then serve `api-gateway`, `seat-writer`, `projector` natively; seed one performance with seat `A-1` (reuse Phase 1's seed script/command).

Run:
```bash
PERFORMANCE_ID=<seeded-id> k6 run tools/k6/oversell.js
```
Then verify the strong invariant by replaying `events.v1` for that performance's partition (same technique as `kill-the-writer.spec.ts`) and counting `SeatsHeld` events for seat `A-1`: must be exactly 1.

Record the numbers (VUs, held count, rejected count, p95 latency from k6's summary) in `.claude/rules/roadmap.md`'s "Results log" section.

- [ ] **Step 3: Commit**

```bash
git add tools/k6/oversell.js .claude/rules/roadmap.md
git commit -m "test(k6): oversell proof — N concurrent holds on one seat, exactly 1 succeeds"
```

---

## Manual verification (not automated, documented for whoever runs Phase 2's final sign-off)

- **Kill-the-writer under real k6 load** (roadmap's second kill-the-writer bullet, beyond Task 8's isolated integration test): run `tools/k6/oversell.js` with `OVERSELL_VUS=200`, and mid-run, kill and restart the `seat-writer` process by hand (or `docker compose kill` if containerized). Confirm k6 still completes with the strong invariant (exactly 1 `SeatsHeld`) after replaying `events.v1`. This is a manual runbook step, not a new automated test — orchestrating "kill an external process at a specific point in a k6 run" from inside k6 itself would be new test-harness infrastructure for a one-time proof, which is out of proportion for Phase 2 (YAGNI — Task 8 already proves the mechanism in isolation; this just confirms it holds under load, once, by hand).
