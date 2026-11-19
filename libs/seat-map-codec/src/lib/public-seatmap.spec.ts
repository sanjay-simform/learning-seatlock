import { describe, expect, it } from 'vitest';
import type { DomainEvent } from '@seatlock/domain';
import { publicSeatDeltas, publicSeatMap } from './public-seatmap.js';
import { holdFields, seedFields, soldFields } from './redis-projection.js';

const hashOf = (...fieldLists: string[][]) => {
  const hash: Record<string, string> = {};
  for (const fields of fieldLists) for (let i = 0; i < fields.length; i += 2) hash[fields[i]!] = fields[i + 1]!;
  return hash;
};

describe('public seat map never carries holdId (checkout capability)', () => {
  it('snapshot: held/sold seats have no holdId key', () => {
    const seats = [
      { seatId: 'A-1', section: 'orch', priceTierId: 't' },
      { seatId: 'A-2', section: 'orch', priceTierId: 't' },
    ];
    const rows = publicSeatMap(hashOf(seedFields(seats), holdFields(['A-1'], 'secret-hold'), soldFields(['A-2'], 'secret-hold')));
    expect(rows).toEqual([
      { seatId: 'A-1', section: 'orch', priceTierId: 't', status: 'HELD' },
      { seatId: 'A-2', section: 'orch', priceTierId: 't', status: 'SOLD' },
    ]);
    expect(JSON.stringify(rows)).not.toContain('secret-hold');
  });

  it('deltas: every seat-changing event, no holdId', () => {
    const p = 'perf-1';
    const events: DomainEvent[] = [
      { type: 'PerformanceSeeded', performanceId: p, seats: [{ seatId: 'A-1', section: 'orch', priceTierId: 't' }] },
      { type: 'SeatsHeld', performanceId: p, seatIds: ['A-1'], holdId: 'secret-hold', heldAtMs: 1 },
      { type: 'HoldExpired', performanceId: p, seatIds: ['A-1'], holdId: 'secret-hold' },
      { type: 'ReservationConfirmed', performanceId: p, seatIds: ['A-1'], holdId: 'secret-hold' },
      { type: 'PerformanceCancelled', performanceId: p, seatIds: ['A-1'] },
    ];
    expect(events.map(publicSeatDeltas)).toEqual([
      [{ seatId: 'A-1', section: 'orch', priceTierId: 't', status: 'AVAILABLE' }],
      [{ seatId: 'A-1', status: 'HELD' }],
      [{ seatId: 'A-1', status: 'AVAILABLE' }],
      [{ seatId: 'A-1', status: 'SOLD' }],
      [{ seatId: 'A-1', status: 'CANCELLED' }],
    ]);
  });

  it('rejections push nothing', () => {
    expect(
      publicSeatDeltas({ type: 'HoldConfirmRejected', performanceId: 'p', holdId: 'secret-hold', reason: 'HOLD_NOT_FOUND' }),
    ).toEqual([]);
  });
});
