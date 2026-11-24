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
// Test-only override (saga e2e): snapshots hold offsets of the events topic, so they must follow it.
const snapshotsTopic = process.env['SEAT_WRITER_SNAPSHOTS_TOPIC'] ?? SNAPSHOTS_TOPIC;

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
  /** Only these performances get a row. A performance with no event since its last row is skipped: its old
   *  row still describes it exactly (restore replays from the completion marker's offset, and a skipped
   *  performance has no event after its row), and writing it again only adds a redundant multi-MB copy to a
   *  compacted topic. Omit to write every performance. */
  readonly onlyPerformances?: ReadonlySet<string>;
}

/** Snapshots the performances currently known in `partition` (all, or `onlyPerformances`), plus the
 *  idempotency LRU, all at the same `offset` -- every row from one call shares
 *  it by construction, since they're all written from the same in-memory
 *  snapshot instant. */
export async function writeSnapshot(options: WriteSnapshotOptions): Promise<void> {
  const { producer, partition, state, offset, idempotencyKeys, onlyPerformances } = options;
  const meta = { correlationId: `snapshot-${partition}-${offset}`, causationId: `snapshot-${partition}-${offset}` };

  for (const [performanceId, seats] of groupByPerformance(state)) {
    if (onlyPerformances && !onlyPerformances.has(performanceId)) continue;
    const packed = encodePartitionSnapshot({ performanceId, seats, offset }, meta);
    await producer.send(snapshotsTopic, `${performanceId}:${partition}`, packed, partition);
  }

  const packedKeys = encodeIdempotencyKeys({ partition, keys: idempotencyKeys, offset }, meta);
  await producer.send(snapshotsTopic, `${IDEMPOTENCY_ROW_PREFIX}${partition}`, packedKeys, partition);
}

export interface RestoredSnapshot {
  readonly state: SeatMapState;
  readonly idempotencyKeys: readonly string[];
  /** events.v1 offset of the last COMPLETE snapshot, i.e. the offset on the idempotency row, which
   *  `writeSnapshot` produces LAST: replay resumes at `offset + 1`; -1 when no snapshot was ever completed
   *  (replay from 0). A crash in the middle of a snapshot leaves performance rows at a newer offset than this
   *  and no marker for them, so the max row offset must never be used as the replay start: a performance
   *  whose row had not been rewritten yet would silently lose the events in between. */
  readonly offset: number;
  /** Per performance: the events.v1 offset its (latest) row is accurate to. A row newer than `offset` comes
   *  from an unfinished snapshot and already contains every event up to its own offset, so the replay must
   *  not apply those events to that performance a second time. */
  readonly rowOffsets: ReadonlyMap<string, number>;
}

/** Reads every row for `partition` from the snapshots topic (same partition
 *  number across commands/events/snapshots -- see the plan's Global Constraints)
 *  and merges the latest state per performance. Cheap: the topic is compacted,
 *  so at most one row per key survives. */
export async function readSnapshot(brokers: string, partition: number): Promise<RestoredSnapshot> {
  const state: Record<string, SeatState> = {}; // filled in place: a per-seat `{...state}` copy made restore O(seats^2)
  const rowOffsets = new Map<string, number>();
  let idempotencyKeys: readonly string[] = [];
  let offset = -1;

  await replayPartitionToEnd({
    brokers,
    topic: snapshotsTopic,
    partition,
    fromOffset: 0,
    onMessage: (message: Message) => {
      if (!message.value) return;
      const envelope = unpackEnvelope(message.value);

      const partitionSnapshot = decodePartitionSnapshot(envelope);
      if (partitionSnapshot) {
        for (const [seatId, seat] of Object.entries(partitionSnapshot.seats)) {
          state[`${partitionSnapshot.performanceId}::${seatId}`] = seat;
        }
        // Log order is write order, so the last row for a performance is its newest.
        rowOffsets.set(
          partitionSnapshot.performanceId,
          Math.max(rowOffsets.get(partitionSnapshot.performanceId) ?? -1, partitionSnapshot.offset),
        );
        return;
      }

      const keysSnapshot = decodeIdempotencyKeys(envelope);
      if (keysSnapshot) {
        idempotencyKeys = keysSnapshot.keys;
        offset = Math.max(offset, keysSnapshot.offset);
      }
    },
  });

  return { state, idempotencyKeys, offset, rowOffsets };
}

export function newIdempotencyCache(capacity: number, restored: readonly string[]): IdempotencyCache {
  const cache = new IdempotencyCache(capacity);
  cache.restore(restored);
  return cache;
}
