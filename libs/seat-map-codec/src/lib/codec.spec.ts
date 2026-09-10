import { describe, expect, it } from 'vitest';
import type { Command, DomainEvent } from '@seatlock/domain';
import { unpackEnvelope } from '@seatlock/messaging';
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
});
