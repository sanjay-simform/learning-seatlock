import 'reflect-metadata';
import { generateKeyPairSync } from 'node:crypto';
import { NotFoundException, UnauthorizedException } from '@nestjs/common';
import { describe, expect, it } from 'vitest';
import { readGatesConfig } from './gate-key.js';
import { GateQueryService, MAX_REPORT_TICKETS } from './gate-query.service.js';
import { GatesController } from './gates.controller.js';

const KEY = 'k'.repeat(32);
const PEM = generateKeyPairSync('ed25519').privateKey.export({ type: 'pkcs8', format: 'pem' }).toString();
const config = readGatesConfig({ GATES_ENABLED: 'true', GATE_SYNC_KEY: KEY, TICKET_SIGNING_KEY: PEM });

interface Data { hashes: Record<string, Record<string, string>>; sets: Record<string, string[]> }
function fakeRedis(d: Data) {
  return {
    hvals: async (k: string) => Object.values(d.hashes[k] ?? {}),
    scard: async (k: string) => (d.sets[k] ?? []).length,
    smembers: async (k: string) => [...(d.sets[k] ?? [])],
    sscan: async (k: string) => ['0', [...(d.sets[k] ?? [])]] as [string, string[]],
    pipeline: () => {
      const ops: (() => unknown)[] = [];
      const p = {
        hgetall: (k: string) => { ops.push(() => d.hashes[k] ?? {}); return p; },
        sismember: (k: string, m: string) => { ops.push(() => ((d.sets[k] ?? []).includes(m) ? 1 : 0)); return p; },
        exec: async () => ops.map((o) => [null, o()]),
      };
      return p;
    },
  };
}
const svc = (d: Partial<Data>) => new GateQueryService(fakeRedis({ hashes: {}, sets: {}, ...d }) as never);

describe('gate report', () => {
  it('derives entered, duplicates (first by ts/gate/seq), revoked-after-scan, rejection counts', async () => {
    const r = await svc({
      hashes: {
        'gate:p:scans': { 'g1#1': 'ACCEPTED', 'g2#1': 'REJECTED_REVOKED', 'g2#2': 'REJECTED_REVOKED', 'g3#1': 'REJECTED_INVALID' },
        'gate:p:ticket:o1:A-1': { 'g2#1': '100', 'g1#7': '100', 'g-#x#3': '200' },
        'gate:p:ticket:constructor': { 'g1#1': '5', 'g2#1': '6' },
      },
      sets: {
        'gate:p:entered': ['o1:A-1', 'o2:B-1', 'constructor'],
        'gate:p:duplicates': ['o1:A-1', 'constructor'],
        'order:perf:p:revoked': ['o2'],
      },
    }).report('p');
    expect(r).toEqual({
      entered: 3,
      duplicates: [
        { ticketId: 'constructor', entryCount: 2, first: { gateId: 'g1', deviceSeq: 1, scannedAtMs: 5 } },
        { ticketId: 'o1:A-1', entryCount: 3, first: { gateId: 'g1', deviceSeq: 7, scannedAtMs: 100 } },
      ],
      scannedAfterRevocation: ['o2:B-1'],
      rejected: { REJECTED_INVALID: 1, REJECTED_REVOKED: 2, REJECTED_DUPLICATE_LOCAL: 0 },
      truncated: false,
    });
  });

  it('empty performance', async () => {
    expect(await svc({}).report('p')).toEqual({
      entered: 0, duplicates: [], scannedAfterRevocation: [],
      rejected: { REJECTED_INVALID: 0, REJECTED_REVOKED: 0, REJECTED_DUPLICATE_LOCAL: 0 }, truncated: false,
    });
  });

  it('truncates entered past the cap and says so', async () => {
    const ids = Array.from({ length: MAX_REPORT_TICKETS + 5 }, (_, i) => `o${i}:A-1`);
    const r = await svc({ sets: { 'gate:p:entered': ids, 'order:perf:p:revoked': ['o0'] } }).report('p');
    expect(r.truncated).toBe(true);
    expect(r.entered).toBe(MAX_REPORT_TICKETS + 5); // true count is reported, the scan is what is capped
    expect(r.scannedAfterRevocation).toEqual(['o0:A-1']);
  });
});

describe('GET gate-report controller', () => {
  const c = (cfg = config) => new GatesController({} as never, svc({}), cfg);
  it('requires the gate key', async () => {
    await expect(c().report('p', undefined)).rejects.toThrow(UnauthorizedException);
    await expect(c().report('p', 'x'.repeat(32))).rejects.toThrow(UnauthorizedException);
    expect((await c().report('p', KEY)).entered).toBe(0);
  });
  it('404 when gates disabled', async () => {
    await expect(c({ enabled: false }).report('p', KEY)).rejects.toThrow(NotFoundException);
  });
});
