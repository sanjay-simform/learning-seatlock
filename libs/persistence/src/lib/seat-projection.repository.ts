// Idempotent by construction: ON CONFLICT DO UPDATE on the natural key
// (performanceId, seatId), never a bare INSERT. See
// .claude/rules/event-sourcing.md#idempotency — assume every event arrives twice.

import { In, type DataSource } from 'typeorm';
import { SeatProjectionEntity } from './seat-projection.entity.js';

export type SeatProjectionRow = Pick<
  SeatProjectionEntity,
  'performanceId' | 'seatId' | 'section' | 'priceTierId' | 'status' | 'holdId'
>;

export function seatProjectionRepository(dataSource: DataSource) {
  const repo = dataSource.getRepository(SeatProjectionEntity);

  return {
    async upsertMany(rows: readonly SeatProjectionRow[]): Promise<void> {
      if (rows.length === 0) return;
      await repo.upsert([...rows], ['performanceId', 'seatId']);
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
      const result = await repo.update({ performanceId, seatId: In([...seatIds]) }, { status: 'HELD', holdId });
      return result.affected ?? 0;
    },

    /** Inverse of markHeld, for HoldExpired. Partial UPDATE, idempotent (running it twice is a no-op). */
    async markAvailable(performanceId: string, seatIds: readonly string[]): Promise<number> {
      if (seatIds.length === 0) return 0;
      const result = await repo.update(
        { performanceId, seatId: In([...seatIds]) },
        { status: 'AVAILABLE', holdId: null },
      );
      return result.affected ?? 0;
    },

    /** ReservationConfirmed: HELD -> SOLD (keeps holdId). Partial UPDATE, idempotent. */
    async markSold(performanceId: string, seatIds: readonly string[], holdId: string): Promise<number> {
      if (seatIds.length === 0) return 0;
      const result = await repo.update({ performanceId, seatId: In([...seatIds]) }, { status: 'SOLD', holdId });
      return result.affected ?? 0;
    },

    /** PerformanceCancelled: seats void, hold cleared. Partial UPDATE, idempotent. */
    async markCancelled(performanceId: string, seatIds: readonly string[]): Promise<number> {
      if (seatIds.length === 0) return 0;
      const result = await repo.update(
        { performanceId, seatId: In([...seatIds]) },
        { status: 'CANCELLED', holdId: null },
      );
      return result.affected ?? 0;
    },
  };
}

export type SeatProjectionRepository = ReturnType<typeof seatProjectionRepository>;
