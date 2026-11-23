// Live Redis (Compose infra): the Lua script is the unit under test. Unique performanceId per test, keys deleted after.
import { randomUUID } from 'node:crypto';
import { afterAll, afterEach, describe, expect, it } from 'vitest';
import { encodeTicketScanned } from '@seatlock/gate-codec';
import { applyScan, initialGateState, ticketView, type GateState, type TicketScannedFact } from '@seatlock/domain';
import type { Message } from '@seatlock/messaging';
import { createRedisClient, gateDuplicatesKey, gateEnteredKey, gateScansKey, gateTicketKey } from '@seatlock/messaging';
import { createGateProjectionHandler } from './gate-projection.js';

const redis = createRedisClient();
const handle = createGateProjectionHandler(redis);
const meta = { correlationId: 'c', causationId: 'c' };
const perfs: string[] = [];
const TICKETS = ['o1:A-1', 'o1:A-2', 'o2:B-1', 'constructor', '__proto__'];

function perf(): string {
  const p = `p-${randomUUID()}`;
  perfs.push(p);
  return p;
}
const msg = (f: TicketScannedFact) => ({ value: Buffer.from(encodeTicketScanned(f, meta).bytes), offset: 0 }) as unknown as Message;
const fact = (p: string, o: Partial<TicketScannedFact>): TicketScannedFact => ({
  performanceId: p, ticketId: 'o1:A-1', gateId: 'g1', deviceSeq: 1, scannedAtMs: 1000, outcome: 'ACCEPTED', ...o,
});
async function feed(facts: TicketScannedFact[]) {
  for (const f of facts) await handle(msg(f));
}
async function dump(p: string) {
  const sorted = (h: Record<string, string>) => Object.entries(h).sort(([a], [b]) => a.localeCompare(b));
  return {
    scans: sorted(await redis.hgetall(gateScansKey(p))),
    entered: (await redis.smembers(gateEnteredKey(p))).sort(),
    duplicates: (await redis.smembers(gateDuplicatesKey(p))).sort(),
    tickets: await Promise.all(TICKETS.map(async (t) => [t, sorted(await redis.hgetall(gateTicketKey(p, t)))] as const)),
  };
}
async function clean(p: string) {
  await redis.del(gateScansKey(p), gateEnteredKey(p), gateDuplicatesKey(p), ...TICKETS.map((t) => gateTicketKey(p, t)));
}
afterEach(async () => {
  for (const p of perfs.splice(0)) await clean(p);
});
afterAll(() => {
  redis.disconnect();
});

function facts(p: string): TicketScannedFact[] {
  return [
    fact(p, { gateId: 'g1', deviceSeq: 1, scannedAtMs: 5000 }),
    fact(p, { gateId: 'g1', deviceSeq: 1, scannedAtMs: 3000 }), // same key, lower ts: min wins
    fact(p, { gateId: 'g2', deviceSeq: 1, scannedAtMs: 4000 }), // same ticket, other gate: duplicate
    fact(p, { ticketId: 'o1:A-2', gateId: 'g1', deviceSeq: 2, scannedAtMs: 2000 }),
    fact(p, { ticketId: 'o2:B-1', gateId: 'g3', deviceSeq: 1, scannedAtMs: 7000 }),
    fact(p, { ticketId: 'o2:B-1', gateId: 'g3', deviceSeq: 1, scannedAtMs: 7000, outcome: 'REJECTED_DUPLICATE_LOCAL' }), // same key, accepted wins
    fact(p, { ticketId: 'constructor', gateId: 'g1', deviceSeq: 9, scannedAtMs: 10 }),
    fact(p, { ticketId: '__proto__', gateId: 'g1', deviceSeq: 10, scannedAtMs: 11 }),
    fact(p, { ticketId: 'o1:A-1', gateId: 'g4', deviceSeq: 1, scannedAtMs: 100, outcome: 'REJECTED_REVOKED' }),
    fact(p, { ticketId: 'invalid:g5-1', gateId: 'g5', deviceSeq: 1, scannedAtMs: 100, outcome: 'REJECTED_INVALID' }),
  ];
}
const orders = (a: TicketScannedFact[], seed: number) => {
  const r = [...a];
  let s = seed;
  for (let i = r.length - 1; i > 0; i--) {
    s = (s * 1103515245 + 12345) & 0x7fffffff;
    const j = s % (i + 1);
    [r[i], r[j]] = [r[j]!, r[i]!];
  }
  return r;
};

describe('gate projection (live Redis)', () => {
  it('stores entries per ticket, min scannedAtMs, duplicates + entered sets; rejections touch only scans', async () => {
    const p = perf();
    await feed(facts(p));
    expect(await redis.hgetall(gateTicketKey(p, 'o1:A-1'))).toEqual({ 'g1#1': '3000', 'g2#1': '4000' });
    expect((await redis.smembers(gateDuplicatesKey(p))).sort()).toEqual(['o1:A-1']);
    expect((await redis.smembers(gateEnteredKey(p))).sort()).toEqual(['__proto__', 'constructor', 'o1:A-1', 'o1:A-2', 'o2:B-1']);
    expect(await redis.exists(gateTicketKey(p, 'invalid:g5-1'))).toBe(0);
    expect(await redis.hget(gateScansKey(p), 'g5#1')).toBe('REJECTED_INVALID');
    expect(await redis.hget(gateScansKey(p), 'g3#1')).toBe('ACCEPTED');
  });

  it('identical state for any arrival order and with every fact redelivered; matches the domain fold', async () => {
    const base = perf();
    await feed(facts(base));
    const want = await dump(base);
    let state: GateState = initialGateState;
    for (const f of facts(base)) state = applyScan(state, f);
    for (const seed of [1, 2, 3, 4, 5]) {
      const p = perf();
      const shuffled = orders(facts(p), seed);
      await feed(shuffled);
      await feed(shuffled); // redelivery
      expect(JSON.stringify(await dump(p)).replaceAll(p, base)).toBe(JSON.stringify(want));
      for (const t of TICKETS) {
        const view = ticketView(state, base, t);
        const h = await redis.hgetall(gateTicketKey(p, t));
        const n = Object.keys(h).length;
        expect(n).toBe(view?.entryCount ?? 0);
        expect((await redis.sismember(gateDuplicatesKey(p), t)) === 1).toBe(view?.status === 'DUPLICATE_ENTRY');
        expect((await redis.sismember(gateEnteredKey(p), t)) === 1).toBe(view !== undefined);
        if (view) {
          const all = Object.entries(h).map(([k, ms]) => ({ gateId: k.slice(0, k.lastIndexOf('#')), deviceSeq: Number(k.slice(k.lastIndexOf('#') + 1)), scannedAtMs: Number(ms) }));
          all.sort((a, b) => a.scannedAtMs - b.scannedAtMs || (a.gateId < b.gateId ? -1 : a.gateId > b.gateId ? 1 : 0) || a.deviceSeq - b.deviceSeq);
          expect(all[0]).toEqual(view.first);
        }
      }
    }
  });

  it('rebuild from zero: drop the gate keys, replay, byte-identical state', async () => {
    const p = perf();
    await feed(facts(p));
    const before = JSON.stringify(await dump(p));
    await clean(p);
    expect(await redis.exists(gateScansKey(p))).toBe(0);
    await feed(facts(p));
    expect(JSON.stringify(await dump(p))).toBe(before);
  });

  it('undecodable value is fatal', async () => {
    await expect(handle({ value: Buffer.from([0xff, 0xff, 0xff]), offset: 0 } as unknown as Message)).rejects.toThrow();
  });
});
