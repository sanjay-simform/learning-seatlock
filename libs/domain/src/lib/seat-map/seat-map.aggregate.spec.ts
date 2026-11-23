import { describe, expect, it } from 'vitest';
import { specFor } from '../../testing/machine-spec.js';
import { apply, applyInPlace, initialSeatMapState, type MutableSeatMapState } from './seat-map.aggregate.js';
import { seatMapMachine } from './seat-map.machine.js';
import type { Command, DomainEvent, SeatDef, SeatMapState } from './types.js';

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

describe('hold expiry', () => {
  const seed: DomainEvent = {
    type: 'PerformanceSeeded',
    performanceId: 'p1',
    seats: [
      { seatId: 'A-1', section: 's', priceTierId: 't' },
      { seatId: 'A-2', section: 's', priceTierId: 't' },
    ],
  };
  const held = (holdId: string, expiresAtMs?: number): DomainEvent => ({
    type: 'SeatsHeld',
    performanceId: 'p1',
    seatIds: ['A-1', 'A-2'],
    holdId,
    heldAtMs: 1000,
    ...(expiresAtMs === undefined ? {} : { expiresAtMs }),
  });
  const expired = (holdId: string): DomainEvent => ({
    type: 'HoldExpired',
    performanceId: 'p1',
    seatIds: ['A-1', 'A-2'],
    holdId,
  });
  const expire = (holdId: string, nowMs: number): Command => ({ type: 'ExpireHold', performanceId: 'p1', holdId, nowMs });
  const rejected = (holdId: string, reason: 'HOLD_NOT_FOUND' | 'NOT_YET_EXPIRED') => [
    { type: 'HoldExpireRejected', performanceId: 'p1', holdId, reason },
  ];

  it('HoldSeats with ttl sets expiresAtMs', () => {
    const events = spec.given([seed]).when({
      type: 'HoldSeats', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h1', requestedAtMs: 1000, ttlSeconds: 30,
    });
    expect(events).toEqual([
      { type: 'SeatsHeld', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h1', heldAtMs: 1000, expiresAtMs: 31000 },
    ]);
  });

  it('HoldSeats without ttl has no expiresAtMs', () => {
    const [e] = spec.given([seed]).when({
      type: 'HoldSeats', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h1', requestedAtMs: 1000,
    });
    expect(e).toEqual({ type: 'SeatsHeld', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h1', heldAtMs: 1000 });
  });

  it('ExpireHold at/after expiry frees the seats', () => {
    expect(spec.given([seed, held('h1', 5000)]).when(expire('h1', 5000))).toEqual([expired('h1')]);
  });

  it('ExpireHold before expiry is rejected NOT_YET_EXPIRED', () => {
    expect(spec.given([seed, held('h1', 5000)]).when(expire('h1', 4999))).toEqual(rejected('h1', 'NOT_YET_EXPIRED'));
  });

  it('ExpireHold on a hold with no expiry is rejected NOT_YET_EXPIRED', () => {
    expect(spec.given([seed, held('h1')]).when(expire('h1', 999999))).toEqual(rejected('h1', 'NOT_YET_EXPIRED'));
  });

  it('ExpireHold for unknown hold is rejected HOLD_NOT_FOUND', () => {
    expect(spec.given([seed]).when(expire('nope', 1))).toEqual(rejected('nope', 'HOLD_NOT_FOUND'));
  });

  it('duplicate ExpireHold after expiry is HOLD_NOT_FOUND', () => {
    expect(spec.given([seed, held('h1', 5000), expired('h1')]).when(expire('h1', 6000))).toEqual(
      rejected('h1', 'HOLD_NOT_FOUND'),
    );
  });

  it('stale ExpireHold never frees a later holder', () => {
    expect(
      spec.given([seed, held('h1', 5000), expired('h1'), held('h2', 99999)]).when(expire('h1', 6000)),
    ).toEqual(rejected('h1', 'HOLD_NOT_FOUND'));
  });

  it('after expiry the seat can be held again', () => {
    const events = spec.given([seed, held('h1', 5000), expired('h1')]).when({
      type: 'HoldSeats', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h2', requestedAtMs: 7000,
    });
    expect(events[0]?.type).toBe('SeatsHeld');
  });
});

describe('confirm + cancel', () => {
  const seed: DomainEvent = {
    type: 'PerformanceSeeded',
    performanceId: 'p1',
    seats: [
      { seatId: 'A-1', section: 's', priceTierId: 't' },
      { seatId: 'A-2', section: 's', priceTierId: 't' },
    ],
  };
  const held = (holdId: string, seatIds: string[], expiresAtMs?: number): DomainEvent => ({
    type: 'SeatsHeld',
    performanceId: 'p1',
    seatIds,
    holdId,
    heldAtMs: 1000,
    ...(expiresAtMs === undefined ? {} : { expiresAtMs }),
  });
  const confirmed = (holdId: string, seatIds: string[]): DomainEvent => ({
    type: 'ReservationConfirmed',
    performanceId: 'p1',
    seatIds,
    holdId,
  });
  const confirm = (holdId: string, nowMs: number): Command => ({
    type: 'ConfirmReservation',
    performanceId: 'p1',
    holdId,
    nowMs,
  });
  const confirmRejected = (holdId: string): DomainEvent[] => [
    { type: 'HoldConfirmRejected', performanceId: 'p1', holdId, reason: 'HOLD_NOT_FOUND' },
  ];
  const cancelled: DomainEvent = { type: 'PerformanceCancelled', performanceId: 'p1', seatIds: ['A-1', 'A-2'] };
  const cancel: Command = { type: 'CancelPerformance', performanceId: 'p1', requestedAtMs: 9 };
  const expire = (holdId: string): Command => ({ type: 'ExpireHold', performanceId: 'p1', holdId, nowMs: 999999 });
  const holdA1: Command = {
    type: 'HoldSeats', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h9', requestedAtMs: 5000,
  };

  it('confirm HELD hold -> SOLD', () => {
    const events = spec.given([seed, held('h1', ['A-1', 'A-2'], 5000)]).when(confirm('h1', 4999));
    expect(events).toEqual([confirmed('h1', ['A-1', 'A-2'])]);
    const after = [seed, held('h1', ['A-1', 'A-2'], 5000), ...events];
    // SOLD seats are no longer holdable
    expect(spec.given(after).when(holdA1)[0]?.type).toBe('SeatsHeldRejected');
  });

  it('confirm on a hold without TTL is allowed', () => {
    expect(spec.given([seed, held('h1', ['A-1'])]).when(confirm('h1', 1e12))).toEqual([confirmed('h1', ['A-1'])]);
  });

  it('late confirm after TTL -> HOLD_NOT_FOUND', () => {
    expect(spec.given([seed, held('h1', ['A-1'], 5000)]).when(confirm('h1', 5000))).toEqual(confirmRejected('h1'));
  });

  it('confirm for unknown or other holder -> HOLD_NOT_FOUND, other holder untouched', () => {
    const given = [seed, held('h1', ['A-1'], 5000), held('h2', ['A-2'], 5000)];
    expect(spec.given(given).when(confirm('h3', 1))).toEqual(confirmRejected('h3'));
    const events = spec.given(given).when(confirm('h1', 1));
    expect(events).toEqual([confirmed('h1', ['A-1'])]);
    // h2's seat is untouched: still HELD under h2, so h2 can still be confirmed/expired
    const after = [...given, ...events];
    expect(spec.given(after).when(confirm('h2', 1))).toEqual([confirmed('h2', ['A-2'])]);
    expect(spec.given(after).when(expire('h2'))).toEqual([
      { type: 'HoldExpired', performanceId: 'p1', seatIds: ['A-2'], holdId: 'h2' },
    ]);
  });

  it('partially SOLD hold confirms only the still-HELD seat', () => {
    const given = [seed, held('h1', ['A-1', 'A-2']), confirmed('h1', ['A-1'])];
    expect(spec.given(given).when(confirm('h1', 1))).toEqual([confirmed('h1', ['A-2'])]);
  });

  it('mixed expiry on one hold -> HOLD_NOT_FOUND', () => {
    const given = [seed, held('h1', ['A-1'], 5000), held('h1', ['A-2'], 9000)];
    expect(spec.given(given).when(confirm('h1', 6000))).toEqual(confirmRejected('h1'));
  });

  it('confirm is idempotent for SOLD same hold', () => {
    const given = [seed, held('h1', ['A-1', 'A-2']), confirmed('h1', ['A-1', 'A-2'])];
    expect(spec.given(given).when(confirm('h1', 1))).toEqual([confirmed('h1', ['A-1', 'A-2'])]);
  });

  it('confirm of SOLD under a different hold -> HOLD_NOT_FOUND', () => {
    const given = [seed, held('h1', ['A-1', 'A-2']), confirmed('h1', ['A-1', 'A-2'])];
    expect(spec.given(given).when(confirm('h2', 1))).toEqual(confirmRejected('h2'));
  });

  it('stale ExpireHold after confirm -> HOLD_NOT_FOUND, seat stays SOLD', () => {
    const given = [seed, held('h1', ['A-1'], 5000), confirmed('h1', ['A-1'])];
    expect(spec.given(given).when(expire('h1'))).toEqual([
      { type: 'HoldExpireRejected', performanceId: 'p1', holdId: 'h1', reason: 'HOLD_NOT_FOUND' },
    ]);
    // even a stale HoldExpired event cannot free a SOLD seat
    const stale: DomainEvent = { type: 'HoldExpired', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h1' };
    expect(spec.given([...given, stale]).when(holdA1)[0]?.type).toBe('SeatsHeldRejected');
  });

  it('cancel marks every seat CANCELLED and blocks holds', () => {
    expect(spec.given([seed, held('h1', ['A-1'])]).when(cancel)).toEqual([cancelled]);
    const after = [seed, held('h1', ['A-1']), cancelled];
    expect(spec.given(after).when(holdA1)).toEqual([
      { type: 'SeatsHeldRejected', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h9', reason: 'SEAT_NOT_AVAILABLE' },
    ]);
    expect(spec.given(after).when(expire('h1'))[0]).toMatchObject({ type: 'HoldExpireRejected', reason: 'HOLD_NOT_FOUND' });
    expect(spec.given(after).when(confirm('h1', 1))).toEqual(confirmRejected('h1'));
  });

  it('cancel covers SOLD seats too, and only its own performance', () => {
    const other: DomainEvent = {
      type: 'PerformanceSeeded', performanceId: 'p10', seats: [{ seatId: 'A-1', section: 's', priceTierId: 't' }],
    };
    const given = [seed, other, held('h1', ['A-1']), confirmed('h1', ['A-1'])];
    expect(spec.given(given).when(cancel)).toEqual([cancelled]);
  });

  it('cancel of unknown performance emits nothing', () => {
    expect(spec.given([seed]).when({ type: 'CancelPerformance', performanceId: 'nope', requestedAtMs: 1 })).toEqual([]);
  });

  it('re-cancel of a cancelled performance emits nothing', () => {
    expect(spec.given([seed, cancelled]).when(cancel)).toEqual([]);
  });
});

describe('apply vs applyInPlace', () => {
  const lifecycle: DomainEvent[] = [
    seeded,
    { type: 'SeatsHeld', performanceId: 'perf-1', seatIds: ['A-1', 'A-2'], holdId: 'h1', heldAtMs: 1, expiresAtMs: 99 },
    { type: 'ReservationConfirmed', performanceId: 'perf-1', seatIds: ['A-1', 'A-2'], holdId: 'h1' },
    { type: 'HoldExpired', performanceId: 'perf-1', seatIds: ['A-1'], holdId: 'other' },
    { type: 'PerformanceCancelled', performanceId: 'perf-1', seatIds: ['A-2'] },
  ];

  it('in-place fold ends in exactly the state the pure fold does, after every event', () => {
    const inPlace: MutableSeatMapState = {};
    let pure: SeatMapState = initialSeatMapState;
    for (const event of lifecycle) {
      applyInPlace(inPlace, event);
      pure = apply(pure, event);
      expect(inPlace).toEqual(pure);
    }
  });

  it('pure apply never mutates its input (nor the shared initial state)', () => {
    const before = structuredClone(apply(initialSeatMapState, seeded));
    const state = apply(initialSeatMapState, seeded);
    apply(state, lifecycle[1] as DomainEvent);
    expect(state).toEqual(before);
    expect(initialSeatMapState).toEqual({});
  });
});

describe('hold index', () => {
  // The index is a cache of the state. Drive one state through random commands with the index live
  // (built on the first decide, then maintained by applyInPlace) and check every decision equals the
  // decision on a fresh copy of the same state, whose index is rebuilt from scratch.
  it('incrementally maintained index decides exactly like one rebuilt from the state', () => {
    let seed = 12345;
    const rnd = (n: number) => ((seed = (seed * 1103515245 + 12345) & 0x7fffffff), (seed >>> 8) % n);
    const perfs = ['p1', 'p2'];
    const labels = Array.from({ length: 12 }, (_, i) => ({ seatId: `A-${i + 1}`, section: 's', priceTierId: 't' }));
    const live: MutableSeatMapState = {};
    for (const performanceId of perfs) applyInPlace(live, { type: 'PerformanceSeeded', performanceId, seats: labels });
    let now = 1000;
    let sawHeld = 0;
    let sawExpired = 0;
    let sawConfirmed = 0;
    for (let step = 0; step < 3000; step++) {
      now += rnd(400);
      const performanceId = perfs[rnd(2)] as string;
      const holdId = `h${rnd(6)}`;
      const k = rnd(100);
      const command: Command =
        k < 48
          ? { type: 'HoldSeats', performanceId, holdId, seatIds: [`A-${rnd(12) + 1}`, `A-${rnd(12) + 1}`].filter((v, i, a) => a.indexOf(v) === i), requestedAtMs: now, ttlSeconds: 1 }
          : k < 96
            ? { type: 'ExpireHold', performanceId, holdId, nowMs: now }
            : step === 2500
              ? { type: 'CancelPerformance', performanceId, requestedAtMs: now } // cancelled seats are terminal, so only once, late
              : { type: 'ConfirmReservation', performanceId, holdId, nowMs: now };
      const events = seatMapMachine.decide(live, command);
      expect(events).toEqual(seatMapMachine.decide({ ...live }, command));
      for (const event of events) {
        applyInPlace(live, event);
        sawHeld += event.type === 'SeatsHeld' ? 1 : 0;
        sawExpired += event.type === 'HoldExpired' ? 1 : 0;
        sawConfirmed += event.type === 'ReservationConfirmed' ? 1 : 0;
      }
    }
    // the walk must actually exercise the index, not just reject everything
    expect(sawHeld).toBeGreaterThan(50);
    expect(sawExpired).toBeGreaterThan(20);
    expect(sawConfirmed).toBeGreaterThan(5);
  });
});
