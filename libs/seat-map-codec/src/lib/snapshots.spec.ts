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

  it('PartitionSnapshot keeps expiresAtMs on held seats and omits it otherwise', () => {
    const seats: Record<string, SeatState> = {
      'A-1': { status: 'HELD', section: 's', priceTierId: 't', holdId: 'h', expiresAtMs: 123 },
      'A-2': { status: 'HELD', section: 's', priceTierId: 't', holdId: 'h2' },
    };
    const packed = encodePartitionSnapshot({ performanceId: 'p', seats, offset: 1 }, meta);
    const decoded = decodePartitionSnapshot(unpackEnvelope(packed.bytes));
    expect(decoded?.seats).toEqual(seats);
    expect('expiresAtMs' in (decoded?.seats['A-2'] ?? {})).toBe(false);
  });

  it('PartitionSnapshot keeps SOLD (holdId, no expiry) and CANCELLED seats', () => {
    const seats: Record<string, SeatState> = {
      'A-1': { status: 'SOLD', section: 's', priceTierId: 't', holdId: 'h1' },
      'A-2': { status: 'CANCELLED', section: 's', priceTierId: 't' },
    };
    const packed = encodePartitionSnapshot({ performanceId: 'p', seats, offset: 1 }, meta);
    expect(decodePartitionSnapshot(unpackEnvelope(packed.bytes))?.seats).toEqual(seats);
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
