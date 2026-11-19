import { describe, expect, it } from 'vitest';
import type { Command, DomainEvent } from '@seatlock/domain';
import { create } from '@bufbuild/protobuf';
import { HoldConfirmRejectedSchema } from '@seatlock/contracts';
import { packEnvelope, unpackEnvelope } from '@seatlock/messaging';
import { decodeCommand, encodeCommand } from './commands.js';
import { decodeEvent, encodeEvent } from './events.js';

const meta = { correlationId: 'corr-1', causationId: 'cause-1' };

describe('command codec round-trips', () => {
  it('SeedPerformance', () => {
    const command: Command = {
      type: 'SeedPerformance',
      performanceId: 'perf-1',
      seats: [{ seatId: 'A-1', section: 'orchestra', priceTierId: 'tier-standard' }],
      requestedAtMs: 1_700_000_000_000,
    };
    const packed = encodeCommand(command, meta);
    const decoded = decodeCommand(unpackEnvelope(packed.bytes));
    expect(decoded).toEqual(command);
  });

  it('HoldSeats', () => {
    const command: Command = {
      type: 'HoldSeats',
      performanceId: 'perf-1',
      seatIds: ['A-1', 'A-2'],
      holdId: 'hold-1',
      requestedAtMs: 1_700_000_001_000,
    };
    const packed = encodeCommand(command, meta);
    const decoded = decodeCommand(unpackEnvelope(packed.bytes));
    expect(decoded).toEqual(command);
  });

  it('ConfirmReservation', () => {
    const command: Command = { type: 'ConfirmReservation', performanceId: 'perf-1', holdId: 'hold-1', nowMs: 1_700_000_002_000 };
    expect(decodeCommand(unpackEnvelope(encodeCommand(command, meta).bytes))).toEqual(command);
  });

  it('CancelPerformance', () => {
    const command: Command = { type: 'CancelPerformance', performanceId: 'perf-1', requestedAtMs: 1_700_000_003_000 };
    expect(decodeCommand(unpackEnvelope(encodeCommand(command, meta).bytes))).toEqual(command);
  });

  it('mirrors correlation/causation into headers', () => {
    const command: Command = {
      type: 'HoldSeats',
      performanceId: 'perf-1',
      seatIds: ['A-1'],
      holdId: 'hold-1',
      requestedAtMs: 1,
    };
    const packed = encodeCommand(command, meta);
    expect(packed.headers['correlationId']).toBe('corr-1');
    expect(packed.headers['causationId']).toBe('cause-1');
    expect(packed.headers['eventId']).toBe(packed.eventId);
  });
});

describe('event codec round-trips', () => {
  it('PerformanceSeeded', () => {
    const event: DomainEvent = {
      type: 'PerformanceSeeded',
      performanceId: 'perf-1',
      seats: [{ seatId: 'A-1', section: 'orchestra', priceTierId: 'tier-standard' }],
    };
    const decoded = decodeEvent(unpackEnvelope(encodeEvent(event, meta).bytes));
    expect(decoded).toEqual(event);
  });

  it('PerformanceSeedRejected', () => {
    const event: DomainEvent = {
      type: 'PerformanceSeedRejected',
      performanceId: 'perf-1',
      reason: 'PERFORMANCE_ALREADY_SEEDED',
    };
    const decoded = decodeEvent(unpackEnvelope(encodeEvent(event, meta).bytes));
    expect(decoded).toEqual(event);
  });

  it('SeatsHeld', () => {
    const event: DomainEvent = {
      type: 'SeatsHeld',
      performanceId: 'perf-1',
      seatIds: ['A-1'],
      holdId: 'hold-1',
      heldAtMs: 1_700_000_000_000,
    };
    const decoded = decodeEvent(unpackEnvelope(encodeEvent(event, meta).bytes));
    expect(decoded).toEqual(event);
  });

  it('SeatsHeldRejected, every reason', () => {
    for (const reason of ['SEAT_NOT_AVAILABLE', 'SEAT_UNKNOWN'] as const) {
      const event: DomainEvent = {
        type: 'SeatsHeldRejected',
        performanceId: 'perf-1',
        seatIds: ['A-1'],
        holdId: 'hold-1',
        reason,
      };
      const decoded = decodeEvent(unpackEnvelope(encodeEvent(event, meta).bytes));
      expect(decoded).toEqual(event);
    }
  });
});

describe('unknown wire types', () => {
  it('decodeCommand returns undefined for an unrecognized envelope type', () => {
    const envelope = unpackEnvelope(
      encodeEvent({ type: 'SeatsHeld', performanceId: 'p', seatIds: [], holdId: 'h', heldAtMs: 0 }, meta).bytes,
    );
    // an event envelope handed to the command decoder — must not throw
    expect(decodeCommand(envelope)).toBeUndefined();
  });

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

  it('ReservationConfirmed', () => {
    const event: DomainEvent = { type: 'ReservationConfirmed', performanceId: 'perf-1', seatIds: ['A-1', 'A-2'], holdId: 'h1' };
    expect(decodeEvent(unpackEnvelope(encodeEvent(event, meta).bytes))).toEqual(event);
  });

  it('HoldConfirmRejected', () => {
    const event: DomainEvent = { type: 'HoldConfirmRejected', performanceId: 'perf-1', holdId: 'h1', reason: 'HOLD_NOT_FOUND' };
    expect(decodeEvent(unpackEnvelope(encodeEvent(event, meta).bytes))).toEqual(event);
  });

  it('HoldConfirmRejected with an unknown/unspecified reason still decodes (as HOLD_NOT_FOUND)', () => {
    for (const reason of [0, 999]) {
      const wire = create(HoldConfirmRejectedSchema, { performanceId: 'perf-1', holdId: 'h1', reason });
      expect(decodeEvent(unpackEnvelope(packEnvelope(HoldConfirmRejectedSchema, wire, meta).bytes))).toEqual({
        type: 'HoldConfirmRejected',
        performanceId: 'perf-1',
        holdId: 'h1',
        reason: 'HOLD_NOT_FOUND',
      });
    }
  });

  it('PerformanceCancelled', () => {
    const event: DomainEvent = { type: 'PerformanceCancelled', performanceId: 'perf-1', seatIds: ['A-1'] };
    expect(decodeEvent(unpackEnvelope(encodeEvent(event, meta).bytes))).toEqual(event);
  });
});
