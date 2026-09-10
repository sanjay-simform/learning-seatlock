import { describe, expect, it } from 'vitest';
import { specFor } from '../../testing/machine-spec.js';
import { seatMapMachine } from './seat-map.machine.js';
import type { DomainEvent, SeatDef } from './types.js';

const seats: readonly SeatDef[] = [
  { seatId: 'A-1', section: 'orchestra', priceTierId: 'tier-standard' },
  { seatId: 'A-2', section: 'orchestra', priceTierId: 'tier-standard' },
];

const seeded: DomainEvent = {
  type: 'PerformanceSeeded',
  performanceId: 'perf-1',
  seats,
};

const spec = specFor(seatMapMachine);

describe('seat-map aggregate', () => {
  it('seeds an empty performance', () => {
    const events = spec.given([]).when({
      type: 'SeedPerformance',
      performanceId: 'perf-1',
      seats,
      requestedAtMs: 1,
    });

    expect(events).toEqual([seeded]);
  });

  it('rejects re-seeding a performance that already has seats', () => {
    const events = spec.given([seeded]).when({
      type: 'SeedPerformance',
      performanceId: 'perf-1',
      seats,
      requestedAtMs: 2,
    });

    expect(events).toEqual([
      {
        type: 'PerformanceSeedRejected',
        performanceId: 'perf-1',
        reason: 'PERFORMANCE_ALREADY_SEEDED',
      },
    ]);
  });

  it('holds an available seat', () => {
    const events = spec.given([seeded]).when({
      type: 'HoldSeats',
      performanceId: 'perf-1',
      seatIds: ['A-1'],
      holdId: 'hold-1',
      requestedAtMs: 100,
    });

    expect(events).toEqual([
      {
        type: 'SeatsHeld',
        performanceId: 'perf-1',
        seatIds: ['A-1'],
        holdId: 'hold-1',
        heldAtMs: 100,
      },
    ]);
  });

  it('rejects holding a seat that is already held — the oversell-prevention path', () => {
    const alreadyHeld: DomainEvent = {
      type: 'SeatsHeld',
      performanceId: 'perf-1',
      seatIds: ['A-1'],
      holdId: 'hold-1',
      heldAtMs: 100,
    };

    const events = spec.given([seeded, alreadyHeld]).when({
      type: 'HoldSeats',
      performanceId: 'perf-1',
      seatIds: ['A-1'],
      holdId: 'hold-2',
      requestedAtMs: 200,
    });

    expect(events).toEqual([
      {
        type: 'SeatsHeldRejected',
        performanceId: 'perf-1',
        seatIds: ['A-1'],
        holdId: 'hold-2',
        reason: 'SEAT_NOT_AVAILABLE',
      },
    ]);
  });

  it('rejects holding an unknown seat', () => {
    const events = spec.given([seeded]).when({
      type: 'HoldSeats',
      performanceId: 'perf-1',
      seatIds: ['Z-99'],
      holdId: 'hold-3',
      requestedAtMs: 300,
    });

    expect(events).toEqual([
      {
        type: 'SeatsHeldRejected',
        performanceId: 'perf-1',
        seatIds: ['Z-99'],
        holdId: 'hold-3',
        reason: 'SEAT_UNKNOWN',
      },
    ]);
  });

  it('keeps two performances sharing a partition fully isolated — same seat label, no cross-talk', () => {
    // One partition holds many performances (hash-partitioned by performanceId),
    // and every venue reuses labels like "A-1". Regression for a real bug: state
    // was once keyed by bare seatId, so this scenario would have let perf-2's
    // seed reject perf-1's hold, or worse, let holding perf-1's "A-1" also mark
    // perf-2's "A-1" as held.
    const seededOther: DomainEvent = {
      type: 'PerformanceSeeded',
      performanceId: 'perf-2',
      seats: [{ seatId: 'A-1', section: 'orchestra', priceTierId: 'tier-standard' }],
    };

    const holdInOther = spec.given([seeded, seededOther]).when({
      type: 'HoldSeats',
      performanceId: 'perf-2',
      seatIds: ['A-1'],
      holdId: 'hold-x',
      requestedAtMs: 1,
    });
    expect(holdInOther).toEqual([
      { type: 'SeatsHeld', performanceId: 'perf-2', seatIds: ['A-1'], holdId: 'hold-x', heldAtMs: 1 },
    ]);

    const heldInOther: DomainEvent = holdInOther[0] as DomainEvent;
    const holdInFirstStillWorks = spec.given([seeded, seededOther, heldInOther]).when({
      type: 'HoldSeats',
      performanceId: 'perf-1',
      seatIds: ['A-1'],
      holdId: 'hold-y',
      requestedAtMs: 2,
    });
    expect(holdInFirstStillWorks).toEqual([
      { type: 'SeatsHeld', performanceId: 'perf-1', seatIds: ['A-1'], holdId: 'hold-y', heldAtMs: 2 },
    ]);
  });

  it('rejects a multi-seat hold if any one seat is unavailable — all or nothing', () => {
    const alreadyHeld: DomainEvent = {
      type: 'SeatsHeld',
      performanceId: 'perf-1',
      seatIds: ['A-1'],
      holdId: 'hold-1',
      heldAtMs: 100,
    };

    const events = spec.given([seeded, alreadyHeld]).when({
      type: 'HoldSeats',
      performanceId: 'perf-1',
      seatIds: ['A-1', 'A-2'],
      holdId: 'hold-4',
      requestedAtMs: 400,
    });

    expect(events).toEqual([
      {
        type: 'SeatsHeldRejected',
        performanceId: 'perf-1',
        seatIds: ['A-1', 'A-2'],
        holdId: 'hold-4',
        reason: 'SEAT_NOT_AVAILABLE',
      },
    ]);
  });
});
