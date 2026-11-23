import { generateKeyPairSync } from 'node:crypto';
import { signTicket } from '@seatlock/ticket-credential';
import {
  acked,
  applyManifest,
  createScanner,
  pendingBatch,
  scan,
  type Scanner,
  type ScanOutcome,
} from './scanner.js';

const pair = generateKeyPairSync('ed25519');
const priv = pair.privateKey.export({ type: 'pkcs8', format: 'pem' }) as string;
const pub = pair.publicKey.export({ type: 'spki', format: 'pem' }) as string;
const other = generateKeyPairSync('ed25519').privateKey.export({ type: 'pkcs8', format: 'pem' }) as string;

const P = 'perf-1';
const cred = (ticketId: string, performanceId = P) => signTicket(priv, performanceId, ticketId);
const fresh = () => createScanner({ gateId: 'gate-A', publicKeyPem: pub });

function run(s: Scanner, credential: string, nowMs = 1000, perf = P): [Scanner, ScanOutcome] {
  return scan(s, credential, perf, nowMs);
}

function snapshot(s: Scanner): string {
  return JSON.stringify({ ...s, accepted: [...s.accepted].map(([k, v]) => [k, [...v]]), revoked: [...s.revoked] });
}

describe('outcomes', () => {
  it('ACCEPTED for a valid first scan', () => {
    const [s, o] = run(fresh(), cred('t1'));
    expect(o).toBe('ACCEPTED');
    expect(s.outbox).toEqual([
      { performanceId: P, ticketId: 't1', gateId: 'gate-A', deviceSeq: 1, scannedAtMs: 1000, outcome: 'ACCEPTED' },
    ]);
  });

  it('REJECTED_DUPLICATE_LOCAL on the second scan of the same ticket', () => {
    const [s1] = run(fresh(), cred('t1'));
    const [s2, o] = run(s1, cred('t1'), 2000);
    expect(o).toBe('REJECTED_DUPLICATE_LOCAL');
    expect(s2.outbox.map((e) => e.deviceSeq)).toEqual([1, 2]);
  });

  it('REJECTED_INVALID: garbage, wrong key, other performance; ticketId empty, still sequenced', () => {
    let s = fresh();
    const outs: ScanOutcome[] = [];
    for (const c of ['garbage', signTicket(other, P, 't1'), cred('t1', 'perf-2')]) {
      const [n, o] = run(s, c);
      s = n;
      outs.push(o);
    }
    expect(outs).toEqual(['REJECTED_INVALID', 'REJECTED_INVALID', 'REJECTED_INVALID']);
    expect(s.outbox.map((e) => [e.deviceSeq, e.ticketId, e.performanceId])).toEqual([
      [1, '', P],
      [2, '', P],
      [3, '', P],
    ]);
    expect(s.accepted.size).toBe(0);
  });

  it('REJECTED_REVOKED after a manifest revokes the ticket', () => {
    const s0 = applyManifest(fresh(), { revoked: ['t1'], generatedAtMs: 10 });
    const [s1, o] = run(s0, cred('t1'));
    expect(o).toBe('REJECTED_REVOKED');
    expect(s1.accepted.size).toBe(0);
    expect(s1.outbox[0]?.ticketId).toBe('t1');
  });

  it('revoked beats duplicate; invalid beats revoked', () => {
    const [s1] = run(fresh(), cred('t1'));
    const s2 = applyManifest(s1, { revoked: ['t1', 't2'], generatedAtMs: 10 });
    expect(run(s2, cred('t1'))[1]).toBe('REJECTED_REVOKED');
    expect(run(s2, signTicket(other, P, 't2'))[1]).toBe('REJECTED_INVALID');
  });
});

describe('manifest', () => {
  it('ignores an older manifest, re-applies an equal one idempotently', () => {
    const s1 = applyManifest(fresh(), { revoked: ['a'], generatedAtMs: 100 });
    const stale = applyManifest(s1, { revoked: [], generatedAtMs: 50 });
    expect(stale).toBe(s1);
    const same = applyManifest(s1, { revoked: ['a'], generatedAtMs: 100 });
    expect([...same.revoked]).toEqual(['a']);
    const newer = applyManifest(s1, { revoked: ['b'], generatedAtMs: 200 });
    expect([...newer.revoked]).toEqual(['b']);
    expect(newer.manifestAtMs).toBe(200);
  });
});

describe('hostile ids', () => {
  it.each(['constructor', '__proto__', 'toString', 'hasOwnProperty'])('%s behaves like any id', (id) => {
    let s = fresh();
    let o: ScanOutcome;
    [s, o] = run(s, cred(id));
    expect(o).toBe('ACCEPTED');
    [s, o] = run(s, cred(id));
    expect(o).toBe('REJECTED_DUPLICATE_LOCAL');
    [s, o] = run(s, cred(id + 'x'));
    expect(o).toBe('ACCEPTED');
    s = applyManifest(s, { revoked: [id], generatedAtMs: 5 });
    expect(run(s, cred(id))[1]).toBe('REJECTED_REVOKED');
  });
});

describe('immutability', () => {
  it('scan, applyManifest, acked, pendingBatch never mutate their input', () => {
    const [s1] = run(fresh(), cred('t1'));
    const before = snapshot(s1);
    Object.freeze(s1);
    Object.freeze(s1.outbox);
    s1.outbox.forEach(Object.freeze);
    run(s1, cred('t2'));
    run(s1, cred('t1'));
    run(s1, 'garbage');
    applyManifest(s1, { revoked: ['t1'], generatedAtMs: 9 });
    acked(s1, 1);
    pendingBatch(s1, 5);
    expect(snapshot(s1)).toBe(before);
  });

  it('pendingBatch does not expose the outbox for mutation', () => {
    const [s1] = run(fresh(), cred('t1'));
    pendingBatch(s1, 5).pop();
    expect(s1.outbox).toHaveLength(1);
  });
});

describe('offline partition', () => {
  const scan100 = () => {
    let s = fresh();
    for (let i = 1; i <= 100; i++) s = run(s, cred(`t${i}`), i)[0];
    return s;
  };

  it('100 scans, two chunks, one lost ack -> empty outbox, gapless 1..100', () => {
    let s = scan100();
    const delivered = new Set<number>();
    const deliver = (b: { deviceSeq: number }[]) => b.forEach((e) => delivered.add(e.deviceSeq));

    const b1 = pendingBatch(s, 50);
    expect(b1.map((e) => e.deviceSeq)).toEqual(Array.from({ length: 50 }, (_, i) => i + 1));
    deliver(b1); // ack lost: state unchanged
    const b1again = pendingBatch(s, 50);
    expect(b1again).toEqual(b1);
    deliver(b1again);
    s = acked(s, b1again[b1again.length - 1]!.deviceSeq);

    const b2 = pendingBatch(s, 50);
    expect(b2[0]?.deviceSeq).toBe(51);
    deliver(b2);
    s = acked(s, 100);

    expect(s.outbox).toEqual([]);
    expect([...delivered].sort((a, b) => a - b)).toEqual(Array.from({ length: 100 }, (_, i) => i + 1));
  });

  it('stale lower ack after a higher ack is a no-op; ack beyond the end removes only what exists', () => {
    const s = scan100();
    const hi = acked(s, 60);
    expect(hi.outbox).toHaveLength(40);
    expect(acked(hi, 30).outbox).toEqual(hi.outbox);
    expect(acked(hi, 60).outbox).toEqual(hi.outbox);
    expect(acked(s, 10_000).outbox).toEqual([]);
  });

  it('scans between a lost ack and its retry keep increasing seqs', () => {
    let s = scan100();
    const b = pendingBatch(s, 50); // ack lost
    s = run(s, cred('t101'), 101)[0];
    s = run(s, 'garbage', 102)[0];
    expect(s.outbox.slice(-2).map((e) => e.deviceSeq)).toEqual([101, 102]);
    s = acked(s, b[b.length - 1]!.deviceSeq);
    expect(s.outbox.map((e) => e.deviceSeq)).toEqual(Array.from({ length: 52 }, (_, i) => i + 51));
    expect(run(s, cred('t102'), 103)[0].nextSeq).toBe(104);
  });
});

describe('guards and edge cases', () => {
  it('acked ignores NaN/Infinity', () => {
    const [s] = run(fresh(), cred('t1'));
    expect(acked(s, NaN)).toBe(s);
    expect(acked(s, Infinity)).toBe(s);
    expect(acked(s, -Infinity)).toBe(s);
  });

  it('applyManifest ignores non-finite timestamps and does not get poisoned', () => {
    const s1 = applyManifest(fresh(), { revoked: ['a'], generatedAtMs: 100 });
    for (const t of [NaN, Infinity, -Infinity]) expect(applyManifest(s1, { revoked: ['x'], generatedAtMs: t })).toBe(s1);
    const s2 = applyManifest(fresh(), { revoked: ['a'], generatedAtMs: NaN });
    expect(s2.manifestAtMs).toBe(0);
    expect(applyManifest(s1, { revoked: ['b'], generatedAtMs: 50 })).toBe(s1);
  });

  it('pendingBatch with 0 or negative max is empty', () => {
    const [s] = run(fresh(), cred('t1'));
    expect(pendingBatch(s, 0)).toEqual([]);
    expect(pendingBatch(s, -1)).toEqual([]);
  });

  it('dedup is per (performanceId, ticketId); a "|" in performanceId cannot collide', () => {
    let s = fresh();
    expect(run(s, cred('t'), 1, P)[1]).toBe('ACCEPTED');
    [s] = run(s, cred('t'), 1, P);
    expect(run(s, cred('t', 'perf-2'), 2, 'perf-2')[1]).toBe('ACCEPTED');
    const [s2, o] = run(s, cred('t'), 3, 'a|b');
    expect(o).toBe('REJECTED_INVALID');
    expect(run(s2, cred('c', 'a'), 4, 'a')[1]).toBe('ACCEPTED');
    expect(s2.accepted.get('a|b')).toBeUndefined();
  });

  it('revoked ticket scanned twice -> REVOKED both times', () => {
    let s = applyManifest(fresh(), { revoked: ['t1'], generatedAtMs: 1 });
    let o: ScanOutcome;
    [s, o] = run(s, cred('t1'));
    expect(o).toBe('REJECTED_REVOKED');
    [s, o] = run(s, cred('t1'));
    expect(o).toBe('REJECTED_REVOKED');
    expect(s.outbox.map((e) => e.outcome)).toEqual(['REJECTED_REVOKED', 'REJECTED_REVOKED']);
  });

  it('accepted, then revoked by manifest, then rescanned -> REVOKED', () => {
    let [s] = run(fresh(), cred('t1'));
    s = applyManifest(s, { revoked: ['t1'], generatedAtMs: 5 });
    const [s2, o] = run(s, cred('t1'));
    expect(o).toBe('REJECTED_REVOKED');
    expect(s2.outbox.map((e) => e.outcome)).toEqual(['ACCEPTED', 'REJECTED_REVOKED']);
  });

  it('stale manifest after a newer one leaves the newer revoked set intact', () => {
    let s = applyManifest(fresh(), { revoked: ['new'], generatedAtMs: 200 });
    s = applyManifest(s, { revoked: ['old'], generatedAtMs: 100 });
    expect([...s.revoked]).toEqual(['new']);
    expect(run(s, cred('new'))[1]).toBe('REJECTED_REVOKED');
  });
});
