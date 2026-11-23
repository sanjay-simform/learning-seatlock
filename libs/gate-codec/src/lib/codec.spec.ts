import { describe, expect, it } from 'vitest';
import { create } from '@bufbuild/protobuf';
import { ScanOutcome, TicketScannedSchema, type Envelope } from '@seatlock/contracts';
import type { ScanOutcomeName, TicketScannedFact } from '@seatlock/domain';
import { packEnvelope, unpackEnvelope, type EnvelopeMeta } from '@seatlock/messaging';
import { GateCodecError } from './errors.js';
import { decodeTicketScanned, encodeTicketScanned, keyForTicketScanned } from './scan.js';

const meta: EnvelopeMeta = { correlationId: 'corr-1', causationId: 'cause-1' };
const base = { performanceId: 'perf-1', ticketId: 't-1', gateId: 'g1', deviceSeq: 7, scannedAtMs: 1_700_000_000_123 };
const envOf = (init: Parameters<typeof create<typeof TicketScannedSchema>>[1]) =>
  unpackEnvelope(packEnvelope(TicketScannedSchema, create(TicketScannedSchema, init), meta).bytes);

describe('gate codec', () => {
  const outcomes: ScanOutcomeName[] = ['ACCEPTED', 'REJECTED_INVALID', 'REJECTED_REVOKED', 'REJECTED_DUPLICATE_LOCAL'];
  it.each(outcomes)('round-trips %s', (outcome) => {
    const fact: TicketScannedFact = { ...base, outcome };
    const packed = encodeTicketScanned(fact, meta);
    expect(packed.headers['type']).toBeDefined();
    expect(decodeTicketScanned(unpackEnvelope(packed.bytes))).toEqual(fact);
    expect(keyForTicketScanned(fact)).toBe('perf-1');
  });

  it('returns undefined for an unknown envelope type', () => {
    const env = { ...envOf({ ...base, deviceSeq: 1n, scannedAtMs: 1n, outcome: ScanOutcome.ACCEPTED }), type: 'x.Unknown' } as Envelope;
    expect(decodeTicketScanned(env)).toBeUndefined();
  });

  it('throws GateCodecError on empty ids', () => {
    for (const k of ['performanceId', 'ticketId', 'gateId'] as const) {
      const init = { ...base, deviceSeq: 1n, scannedAtMs: 1n, outcome: ScanOutcome.ACCEPTED, [k]: '' };
      expect(() => decodeTicketScanned(envOf(init))).toThrow(GateCodecError);
    }
  });

  it('throws GateCodecError on UNSPECIFIED or unknown outcome', () => {
    const init = { ...base, deviceSeq: 1n, scannedAtMs: 1n };
    expect(() => decodeTicketScanned(envOf(init))).toThrow(GateCodecError);
    expect(() => decodeTicketScanned(envOf({ ...init, outcome: 99 as ScanOutcome }))).toThrow(GateCodecError);
  });

  it('throws GateCodecError on out-of-range deviceSeq / scannedAtMs', () => {
    const ok = { ...base, outcome: ScanOutcome.ACCEPTED };
    const big = BigInt(Number.MAX_SAFE_INTEGER) + 1n;
    for (const bad of [{ deviceSeq: 0n }, { deviceSeq: -1n }, { deviceSeq: big }, { scannedAtMs: -1n }, { scannedAtMs: big }]) {
      expect(() => decodeTicketScanned(envOf({ ...ok, deviceSeq: 1n, scannedAtMs: 1n, ...bad }))).toThrow(GateCodecError);
    }
    expect(decodeTicketScanned(envOf({ ...ok, deviceSeq: 1n, scannedAtMs: 0n }))).toBeDefined();
  });
});
