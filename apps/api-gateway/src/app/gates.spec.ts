import 'reflect-metadata';
import { generateKeyPairSync } from 'node:crypto';
import { ConflictException, NotFoundException, UnauthorizedException } from '@nestjs/common';
import { of } from 'rxjs';
import { describe, expect, it } from 'vitest';
import { decodeTicketScanned } from '@seatlock/gate-codec';
import { DEV_PARTITION_COUNT, SCANS_TOPIC, partitionForKey, unpackEnvelope } from '@seatlock/messaging';
import { verifyTicket } from '@seatlock/ticket-credential';
import { CommandProducerService } from './command-producer.service.js';
import { readGatesConfig, requireGateKey, type GatesConfig } from './gate-key.js';
import { GateQueryService, MAX_MANIFEST_TICKETS } from './gate-query.service.js';
import { GatesController } from './gates.controller.js';
import { MAX_SCANS_PER_SYNC, isTicketId, parseSyncBody, ticketIdForScan } from './scan-input.js';
import { TicketController } from './ticket.controller.js';

const KEY = 'k'.repeat(32);
const { privateKey } = generateKeyPairSync('ed25519');
const PEM = privateKey.export({ type: 'pkcs8', format: 'pem' }).toString();
const env = (o: Record<string, string>) => ({ GATES_ENABLED: 'true', GATE_SYNC_KEY: KEY, TICKET_SIGNING_KEY: PEM, ...o });
const config = readGatesConfig(env({})) as Extract<GatesConfig, { enabled: true }>;

interface Emitted { topic: string; msg: { key: string; value: Buffer; partition: number } }
function fakeProducer() {
  const emitted: Emitted[] = [];
  const client = { emit: (topic: string, msg: Emitted['msg']) => { emitted.push({ topic, msg }); return of(undefined); } };
  return { emitted, svc: new CommandProducerService(client as never) };
}

type Hash = Record<string, string>;
function fakeRedis(orders: Record<string, Hash>, revoked: Record<string, string[]>) {
  return {
    hgetall: async (k: string) => orders[k.replace('order:', '')] ?? {},
    sismember: async (k: string, id: string) => ((revoked[k.split(':')[2] ?? ''] ?? []).includes(id) ? 1 : 0),
    smembers: async (k: string) => [...(revoked[k.split(':')[2] ?? ''] ?? [])],
    pipeline: () => {
      const ids: string[] = [];
      const p = {
        hget: (k: string) => { ids.push(k.replace('order:', '')); return p; },
        exec: async () => ids.map((id) => [null, orders[id]?.['seatIds'] ?? null]),
      };
      return p;
    },
  };
}

const NOW = Date.now();
const scan = (o: Record<string, unknown> = {}) => ({ deviceSeq: 1, scannedAtMs: NOW, outcome: 'ACCEPTED', ticketId: 'o1:A-1', ...o });
const body = (scans: unknown[], performanceId = 'perf-1') => ({ performanceId, scans });

describe('readGatesConfig', () => {
  it('defaults to disabled', () => expect(readGatesConfig({})).toEqual({ enabled: false }));
  it('rejects a bad flag, short key, missing/invalid signing key', () => {
    expect(() => readGatesConfig({ GATES_ENABLED: 'yes' })).toThrow(/GATES_ENABLED/);
    expect(() => readGatesConfig(env({ GATE_SYNC_KEY: 'short' }))).toThrow(/GATE_SYNC_KEY/);
    expect(() => readGatesConfig({ GATES_ENABLED: 'true', GATE_SYNC_KEY: KEY })).toThrow(/TICKET_SIGNING_KEY/);
    expect(() => readGatesConfig(env({ TICKET_SIGNING_KEY: 'garbage' }))).toThrow(/Ed25519/);
    const rsa = generateKeyPairSync('rsa', { modulusLength: 2048 }).privateKey.export({ type: 'pkcs8', format: 'pem' }).toString();
    expect(() => readGatesConfig(env({ TICKET_SIGNING_KEY: rsa }))).toThrow(/Ed25519/);
  });
  it('errors never echo a key', () => {
    for (const e of [env({ GATE_SYNC_KEY: 'short-secret' }), env({ TICKET_SIGNING_KEY: 'garbage-secret' })]) {
      try { readGatesConfig(e); } catch (err) { expect(String(err)).not.toMatch(/short-secret|garbage-secret/); }
    }
  });
  it('accepts base64-encoded PEM and derives the same public key', () => {
    const b64 = readGatesConfig(env({ TICKET_SIGNING_KEY: Buffer.from(PEM).toString('base64') }));
    expect(b64).toEqual(config);
  });
});

describe('requireGateKey', () => {
  it('401 on missing, wrong, different-length; passes on exact', () => {
    for (const bad of [undefined, '', 'x', [KEY, KEY], [KEY], KEY + 'x', 'z'.repeat(32)]) expect(() => requireGateKey(config, bad)).toThrow(UnauthorizedException);
    expect(() => requireGateKey(config, KEY)).not.toThrow();
  });
});

describe('ticket ids', () => {
  it('isTicketId: exactly two SAFE_ID parts', () => {
    expect(isTicketId('o1:A-1')).toBe(true);
    for (const b of ['o1', 'o1::A-1', 'o1:a:b', ':A-1', 'o1:', 'o 1:A', 5, undefined, `${'a'.repeat(65)}:b`]) expect(isTicketId(b)).toBe(false);
    expect(isTicketId(`${'a'.repeat(64)}:${'b'.repeat(64)}`)).toBe(true);
  });
  it('REJECTED_INVALID needs "" and is substituted; others need a real id', () => {
    expect(ticketIdForScan('REJECTED_INVALID', '', 'g1', 7)).toBe('invalid:g1-7');
    expect(ticketIdForScan('REJECTED_INVALID', 'o1:A-1', 'g1', 7)).toBeUndefined();
    expect(ticketIdForScan('ACCEPTED', '', 'g1', 7)).toBeUndefined();
    expect(ticketIdForScan('ACCEPTED', 'o1:A-1', 'g1', 7)).toBe('o1:A-1');
  });
});

describe('parseSyncBody', () => {
  it('accepts 500, rejects 501 and 0', () => {
    const many = (n: number) => body(Array.from({ length: n }, (_, i) => scan({ deviceSeq: i + 1 })));
    expect(parseSyncBody('g1', many(MAX_SCANS_PER_SYNC), NOW).facts).toHaveLength(500);
    expect(() => parseSyncBody('g1', many(501), NOW)).toThrow();
    expect(() => parseSyncBody('g1', many(0), NOW)).toThrow();
  });
  it.each([
    ['non-object body', null],
    ['bad performanceId', body([scan()], 'a::b')],
    ['scans not array', { performanceId: 'p', scans: 'x' }],
    ['scan not object', body([5])],
    ['deviceSeq 0', body([scan({ deviceSeq: 0 })])],
    ['deviceSeq float', body([scan({ deviceSeq: 1.5 })])],
    ['deviceSeq string', body([scan({ deviceSeq: '1' })])],
    ['deviceSeq > MAX_SAFE', body([scan({ deviceSeq: Number.MAX_SAFE_INTEGER + 2 })])],
    ['scannedAtMs too old', body([scan({ scannedAtMs: NOW - 31 * 86_400_000 })])],
    ['scannedAtMs too new', body([scan({ scannedAtMs: NOW + 31 * 86_400_000 })])],
    ['scannedAtMs float', body([scan({ scannedAtMs: NOW + 0.5 })])],
    ['outcome unspecified', body([scan({ outcome: 'UNSPECIFIED' })])],
    ['outcome unknown', body([scan({ outcome: 'NOPE' })])],
    ['bad ticketId', body([scan({ ticketId: 'x' })])],
    ['invalid with ticketId', body([scan({ outcome: 'REJECTED_INVALID', ticketId: 'o1:A-1' })])],
  ])('400: %s', (_n, b) => expect(() => parseSyncBody('g1', b, NOW)).toThrow());
});

describe('GatesController', () => {
  const mk = (orders: Record<string, Hash> = {}, revoked: Record<string, string[]> = {}, cfg: GatesConfig = config) => {
    const { emitted, svc } = fakeProducer();
    const q = new GateQueryService(fakeRedis(orders, revoked) as never);
    return { emitted, c: new GatesController(svc, q, cfg) };
  };

  it('auth: missing/wrong key -> 401 on all three routes, nothing produced', async () => {
    const { c, emitted } = mk();
    for (const k of [undefined, 'wrong']) {
      expect(() => c.publicKey(k)).toThrow(UnauthorizedException);
      await expect(c.manifest('perf-1', k)).rejects.toThrow(UnauthorizedException);
      await expect(c.sync('g1', body([scan()]), k)).rejects.toThrow(UnauthorizedException);
    }
    expect(emitted).toHaveLength(0);
  });

  it('public key route returns the SPKI PEM', () => {
    expect(mk().c.publicKey(KEY).publicKeyPem).toContain('BEGIN PUBLIC KEY');
  });

  it('every validation failure produces nothing, even when the bad item is last', async () => {
    const { c, emitted } = mk();
    const good = scan();
    for (const b of [body([good, good, scan({ deviceSeq: 0 })]), body([good, scan({ outcome: 'X' })]), body(Array.from({ length: 501 }, () => good))]) {
      await expect(c.sync('g1', b, KEY)).rejects.toThrow();
    }
    expect(emitted).toHaveLength(0);
  });

  it('manifest failure -> nothing produced; producer failure mid-batch rejects', async () => {
    const { emitted, svc } = fakeProducer();
    const broken = new GateQueryService({ smembers: async () => { throw new Error('redis down'); } } as never);
    await expect(new GatesController(svc, broken, config).sync('g1', body([scan()]), KEY)).rejects.toThrow('redis down');
    expect(emitted).toHaveLength(0);
    let n = 0;
    const flaky = new CommandProducerService({ emit: () => { if (++n === 2) throw new Error('kafka down'); return of(undefined); } } as never);
    const c = new GatesController(flaky, new GateQueryService(fakeRedis({}, {}) as never), config);
    await expect(c.sync('g1', body([scan({ deviceSeq: 1 }), scan({ deviceSeq: 2 })]), KEY)).rejects.toThrow('kafka down');
    expect(n).toBe(2);
  });

  it('happy path: N envelopes on scans.v1, explicit partition, REJECTED_INVALID substituted, 202 body has manifest', async () => {
    const { c, emitted } = mk(
      { o9: { status: 'REFUNDED', seatIds: '["A-1","B-2"]', performanceId: 'perf-1' } },
      { 'perf-1': ['o9'] },
    );
    const res = await c.sync('g1', body([scan({ deviceSeq: 1 }), scan({ deviceSeq: 2, outcome: 'REJECTED_INVALID', ticketId: '' })]), KEY);
    expect(res.accepted).toBe(2);
    expect(res.manifest.revoked).toEqual(['o9:A-1', 'o9:B-2']);
    expect(emitted).toHaveLength(2);
    for (const e of emitted) {
      expect(e.topic).toBe(SCANS_TOPIC);
      expect(e.msg.key).toBe('perf-1');
      expect(e.msg.partition).toBe(partitionForKey('perf-1', DEV_PARTITION_COUNT));
    }
    const facts = emitted.map((e) => decodeTicketScanned(unpackEnvelope(e.msg.value)));
    expect(facts[0]).toMatchObject({ ticketId: 'o1:A-1', gateId: 'g1', deviceSeq: 1, outcome: 'ACCEPTED' });
    expect(facts[1]).toMatchObject({ ticketId: 'invalid:g1-2', outcome: 'REJECTED_INVALID' });
  });
});

describe('manifest', () => {
  it('skips orders without/invalid seatIds; caps and flags truncation', async () => {
    const q = new GateQueryService(fakeRedis(
      { o1: { seatIds: '["A-1"]' }, o2: {}, o3: { seatIds: 'not json' }, o4: { seatIds: '["bad seat","C-3"]' } },
      { p: ['o1', 'o2', 'o3', 'o4'] },
    ) as never);
    expect(await q.manifest('p', 5)).toEqual({ revoked: ['o1:A-1', 'o4:C-3'], generatedAtMs: 5, truncated: false });
    const dup = new GateQueryService(fakeRedis({ o1: { seatIds: '["A-1","A-1"]' } }, { p: ['o1'] }) as never);
    expect((await dup.manifest('p', 1)).revoked).toEqual(['o1:A-1']);
    const seats = JSON.stringify(Array.from({ length: 100 }, (_, i) => `S${i}`));
    const ids = Array.from({ length: 600 }, (_, i) => `o${String(i).padStart(4, '0')}`);
    const big = new GateQueryService(fakeRedis(Object.fromEntries(ids.map((id) => [id, { seatIds: seats }])), { p: ids }) as never);
    const m = await big.manifest('p', 1);
    expect(m.revoked).toHaveLength(MAX_MANIFEST_TICKETS);
    expect(m.truncated).toBe(true);
  });
});

describe('TicketController', () => {
  const mk = (orders: Record<string, Hash>, revoked: Record<string, string[]> = {}, cfg: GatesConfig = config) =>
    new TicketController(new GateQueryService(fakeRedis(orders, revoked) as never), cfg);
  const order = (status: string): Hash => ({ status, performanceId: 'perf-1', seatIds: '["A-1","A-2"]' });

  it('404 unknown, 409 not CONFIRMED, 409 revoked', async () => {
    await expect(mk({}).tickets('nope')).rejects.toThrow(NotFoundException);
    await expect(mk({ o1: order('PAID') }).tickets('o1')).rejects.toThrow(ConflictException);
    await expect(mk({ o1: order('REFUNDED') }).tickets('o1')).rejects.toThrow(ConflictException);
    await expect(mk({ o1: order('CONFIRMED') }, { 'perf-1': ['o1'] }).tickets('o1')).rejects.toThrow(ConflictException);
  });
  it('409 for a CONFIRMED order with no performanceId', async () => {
    await expect(mk({ o1: { status: 'CONFIRMED', seatIds: '["A-1"]' } }).tickets('o1')).rejects.toThrow(ConflictException);
  });
  it('200: credentials verify with the public key', async () => {
    const res = await mk({ o1: order('CONFIRMED') }).tickets('o1');
    expect(res.tickets.map((t) => t.ticketId)).toEqual(['o1:A-1', 'o1:A-2']);
    for (const t of res.tickets) {
      expect(verifyTicket(config.publicKeyPem, t.credential)).toEqual({ performanceId: 'perf-1', ticketId: t.ticketId });
    }
  });
});

describe('disabled', () => {
  it('module registers no gate controllers when GATES_ENABLED is not true', async () => {
    const prev = process.env['GATES_ENABLED'];
    delete process.env['GATES_ENABLED'];
    try {
      const { AppModule } = await import('./app.module.js');
      const controllers: unknown[] = Reflect.getMetadata('controllers', AppModule) ?? [];
      expect(controllers.length).toBeGreaterThan(0);
      expect(controllers).not.toContain(GatesController);
      expect(controllers).not.toContain(TicketController);
    } finally {
      if (prev !== undefined) process.env['GATES_ENABLED'] = prev;
    }
  });
});
