// Idempotent by construction: ON CONFLICT DO UPDATE on the natural key
// (performanceId, seatId), never a bare INSERT. See
// .claude/rules/event-sourcing.md#idempotency — assume every event arrives twice.

import { In, type DataSource } from 'typeorm';
import type { QueryDeepPartialEntity } from 'typeorm/query-builder/QueryPartialEntity.js';
import { SeatProjectionEntity } from './seat-projection.entity.js';

export type SeatProjectionRow = Pick<
  SeatProjectionEntity,
  'performanceId' | 'seatId' | 'section' | 'priceTierId' | 'status' | 'holdId'
>;

// Postgres allows at most 65535 bind parameters per statement; a stadium seed/cancel (50k seats) exceeds it.
const CHUNK = 5000;
function chunks<T>(items: readonly T[]): T[][] {
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += CHUNK) out.push(items.slice(i, i + CHUNK));
  return out;
}

export function seatProjectionRepository(dataSource: DataSource) {
  const repo = dataSource.getRepository(SeatProjectionEntity);

  async function updateSeats(performanceId: string, seatIds: readonly string[], set: QueryDeepPartialEntity<SeatProjectionEntity>): Promise<number> {
    let affected = 0;
    for (const part of chunks(seatIds)) {
      const result = await repo.update({ performanceId, seatId: In(part) }, set);
      affected += result.affected ?? 0;
    }
    return affected;
  }

  return {
    async upsertMany(rows: readonly SeatProjectionRow[]): Promise<void> {
      if (rows.length === 0) return;
      for (const part of chunks(rows)) await repo.upsert(part, ['performanceId', 'seatId']);
    },

    async findByPerformance(performanceId: string): Promise<SeatProjectionEntity[]> {
      return repo.find({ where: { performanceId } });
    },

    /** A hold transitions an EXISTING row (decide() guarantees the seat was
     *  already seeded) — a partial UPDATE, not an upsert; there is no section/
     *  priceTierId to invent for a row that shouldn't need inserting. Returns
     *  the number of rows actually updated so the caller can detect drift
     *  (a hold for a seat with no projected row is a real data-integrity bug,
     *  not something to paper over). */
    async markHeld(performanceId: string, seatIds: readonly string[], holdId: string): Promise<number> {
      if (seatIds.length === 0) return 0;
      return updateSeats(performanceId, seatIds, { status: 'HELD', holdId });
    },

    /** Inverse of markHeld, for HoldExpired. Partial UPDATE, idempotent (running it twice is a no-op). */
    async markAvailable(performanceId: string, seatIds: readonly string[]): Promise<number> {
      if (seatIds.length === 0) return 0;
      return updateSeats(performanceId, seatIds, { status: 'AVAILABLE', holdId: null });
    },

    /** ReservationConfirmed: HELD -> SOLD (keeps holdId). Partial UPDATE, idempotent. */
    async markSold(performanceId: string, seatIds: readonly string[], holdId: string): Promise<number> {
      if (seatIds.length === 0) return 0;
      return updateSeats(performanceId, seatIds, { status: 'SOLD', holdId });
    },

    /** PerformanceCancelled: seats void, hold cleared. Partial UPDATE, idempotent. */
    async markCancelled(performanceId: string, seatIds: readonly string[]): Promise<number> {
      if (seatIds.length === 0) return 0;
      return updateSeats(performanceId, seatIds, { status: 'CANCELLED', holdId: null });
    },
  };
}

export type SeatProjectionRepository = ReturnType<typeof seatProjectionRepository>;
