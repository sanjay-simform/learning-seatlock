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
        expiresAtMs: BigInt(s.expiresAtMs ?? 0),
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
      ...(s.expiresAtMs > 0n ? { expiresAtMs: Number(s.expiresAtMs) } : {}),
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
