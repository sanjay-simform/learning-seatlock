import { describe, expect, it } from 'vitest';
import { applyScan, initialGateState, ticketView } from './index.js';
import type { GateState, ScanOutcomeName, TicketScannedFact } from './types.js';

const P = 'perf-1';
const T = 't-1';
function scan(gateId: string, deviceSeq: number, scannedAtMs: number, outcome: ScanOutcomeName = 'ACCEPTED', ticketId = T): TicketScannedFact {
  return { performanceId: P, ticketId, gateId, deviceSeq, scannedAtMs, outcome };
}
const fold = (facts: TicketScannedFact[], from: GateState = initialGateState) => facts.reduce(applyScan, from);

function deepFreeze<V>(v: V): V {
  if (typeof v === 'object' && v !== null) {
    Object.values(v).forEach(deepFreeze);
    Object.freeze(v);
  }
  return v;
}

describe('gate fold', () => {
  it('no scans -> undefined view', () => {
    expect(ticketView(initialGateState, P, T)).toBeUndefined();
  });

  it('one accepted scan -> ENTERED', () => {
    expect(ticketView(fold([scan('g1', 1, 100)]), P, T)).toEqual({
      status: 'ENTERED',
      first: { gateId: 'g1', deviceSeq: 1, scannedAtMs: 100 },
      entryCount: 1,
    });
  });

  it('two gates -> DUPLICATE_ENTRY, first is the earliest', () => {
    const v = ticketView(fold([scan('g2', 1, 200), scan('g1', 5, 100)]), P, T);
    expect(v).toMatchObject({ status: 'DUPLICATE_ENTRY', entryCount: 2, first: { gateId: 'g1', deviceSeq: 5, scannedAtMs: 100 } });
  });

  it('tie on scannedAtMs breaks by gateId then deviceSeq', () => {
    expect(ticketView(fold([scan('g2', 1, 100), scan('g1', 9, 100)]), P, T)?.first).toMatchObject({ gateId: 'g1' });
    expect(ticketView(fold([scan('g1', 9, 100), scan('g1', 3, 100)]), P, T)?.first).toMatchObject({ deviceSeq: 3 });
  });

  it('same (gateId, deviceSeq) twice -> state unchanged', () => {
    const once = fold([scan('g1', 1, 100)]);
    expect(fold([scan('g1', 1, 100)], once)).toEqual(once);
    expect(ticketView(once, P, T)?.entryCount).toBe(1);
  });

  it('ignores rejected outcomes', () => {
    const rejects: ScanOutcomeName[] = ['REJECTED_INVALID', 'REJECTED_REVOKED', 'REJECTED_DUPLICATE_LOCAL'];
    const s = fold(rejects.map((o, i) => scan('g1', i, 100, o)));
    expect(s).toEqual(initialGateState);
    expect(ticketView(s, P, T)).toBeUndefined();
  });

  it("gate ids containing '#' do not collide", () => {
    const v = ticketView(fold([scan('a#1', 2, 100), scan('a', 12, 100)]), P, T);
    expect(v?.entryCount).toBe(2);
  });

  it('does not mutate its input', () => {
    const frozen = deepFreeze(fold([scan('g1', 1, 100)]));
    expect(() => applyScan(frozen, scan('g2', 1, 50))).not.toThrow();
    expect(frozen).toEqual(fold([scan('g1', 1, 100)]));
  });

  it('property: every permutation and doubled delivery gives deeply equal state', () => {
    const facts = [
      scan('g1', 1, 100),
      scan('g1', 2, 100), // same gate, same timestamp
      scan('g2', 1, 100), // other gate, same timestamp
      scan('g3', 7, 90),
      scan('g3', 8, 300),
      scan('g2', 1, 100, 'REJECTED_DUPLICATE_LOCAL'),
      scan('g1', 1, 60), // conflicting timestamp, same key as g1#1@100
      scan('g1', 1, 100, 'ACCEPTED', 't-2'),
    ];
    const permutations = <V,>(xs: V[]): V[][] =>
      xs.length <= 1 ? [xs] : xs.flatMap((x, i) => permutations([...xs.slice(0, i), ...xs.slice(i + 1)]).map((p) => [x, ...p]));
    const expected = fold(facts);
    const perms = permutations(facts);
    expect(perms).toHaveLength(40320);
    for (const p of perms) {
      expect(fold(p)).toEqual(expected);
      expect(fold([...p, ...p])).toEqual(expected);
    }
    expect(fold(facts.flatMap((f) => [f, f]))).toEqual(expected);
    expect(ticketView(expected, P, T)).toMatchObject({ status: 'DUPLICATE_ENTRY', entryCount: 5, first: { gateId: 'g1', deviceSeq: 1, scannedAtMs: 60 } });
  });

  it('hostile ids (constructor, __proto__, toString) are inert', () => {
    const f = (gateId: string, deviceSeq: number, scannedAtMs: number): TicketScannedFact => ({
      performanceId: 'constructor', ticketId: '__proto__', gateId, deviceSeq, scannedAtMs, outcome: 'ACCEPTED',
    });
    expect(ticketView(initialGateState, 'constructor', '__proto__')).toBeUndefined();
    expect(ticketView(initialGateState, 'toString', 'constructor')).toBeUndefined();
    const one = fold([f('toString', 1, 100)]);
    expect(ticketView(one, 'constructor', '__proto__')).toMatchObject({ status: 'ENTERED', entryCount: 1 });
    const two = fold([f('__proto__', 1, 50), f('toString', 1, 100)]);
    expect(ticketView(two, 'constructor', '__proto__')).toMatchObject({
      status: 'DUPLICATE_ENTRY', entryCount: 2, first: { gateId: '__proto__' },
    });
    expect(fold([f('toString', 1, 100), f('__proto__', 1, 50)])).toEqual(two);
    expect((({}) as unknown as { polluted?: unknown }).polluted).toBeUndefined();
    expect(Object.getPrototypeOf(two.performances)).toBe(Object.prototype);
    expect(Object.keys({})).toEqual([]);
  });

  it('conflicting redelivery of one (gate, seq) keeps the min scannedAtMs in either order', () => {
    const a = fold([scan('g1', 1, 100), scan('g1', 1, 50)]);
    const b = fold([scan('g1', 1, 50), scan('g1', 1, 100)]);
    expect(a).toEqual(b);
    expect(ticketView(a, P, T)?.first.scannedAtMs).toBe(50);
  });
});
