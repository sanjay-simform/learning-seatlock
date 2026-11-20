import { describe, expect, it } from 'vitest';
import { readAdmissionGate, signAdmissionToken, verifyAdmissionToken } from './admission-token.js';

const S = 's'.repeat(32);
const NOW = 1_000_000;

describe('admission token', () => {
  const tok = signAdmissionToken(S, 'p1', 't1', NOW + 1000);
  it('roundtrips', () => {
    expect(tok).toMatch(/^t1\.1001000\.[0-9a-f]{64}$/);
    expect(verifyAdmissionToken(S, 'p1', tok, NOW)).toBe(true);
  });
  it('rejects expired and untilMs == now', () => {
    expect(verifyAdmissionToken(S, 'p1', tok, NOW + 1001)).toBe(false);
    expect(verifyAdmissionToken(S, 'p1', tok, NOW + 1000)).toBe(false);
    expect(verifyAdmissionToken(S, 'p1', tok, NOW + 999)).toBe(true);
  });
  it('rejects another performance, wrong secret, tampered signature/untilMs/ticket', () => {
    expect(verifyAdmissionToken(S, 'p2', tok, NOW)).toBe(false);
    expect(verifyAdmissionToken('x'.repeat(32), 'p1', tok, NOW)).toBe(false);
    const [t, u, h] = tok.split('.') as [string, string, string];
    expect(verifyAdmissionToken(S, 'p1', `${t}.${u}.${h.slice(0, -1)}${h.endsWith('0') ? '1' : '0'}`, NOW)).toBe(false);
    expect(verifyAdmissionToken(S, 'p1', `${t}.${Number(u) + 5000}.${h}`, NOW)).toBe(false);
    expect(verifyAdmissionToken(S, 'p1', `t2.${u}.${h}`, NOW)).toBe(false);
  });
  it.each(['', 'garbage', 'a.b', 'a.b.c.d', 't1.abc.' + 'a'.repeat(64), 't1.1.5.' + 'a'.repeat(64),
    't1.1001000.zz', 't1.1001000.' + 'g'.repeat(64), 't1.1001000.' + 'a'.repeat(63), 't1.1001000.' + 'a'.repeat(66),
    't1.1e6.' + 'a'.repeat(64), 'x'.repeat(100_000), '..'])('false, no throw on %j', (t) => {
    expect(verifyAdmissionToken(S, 'p1', t.slice(0, 120), NOW)).toBe(false);
    expect(verifyAdmissionToken(S, 'p1', t, NOW)).toBe(false);
  });
});

describe('readAdmissionGate', () => {
  it('defaults to disabled', () => expect(readAdmissionGate({})).toEqual({ enabled: false }));
  it('enabled with a 32+ char secret', () =>
    expect(readAdmissionGate({ WAITING_ROOM_ENABLED: 'true', ADMISSION_SECRET: S })).toEqual({ enabled: true, secret: S }));
  it('rejects bad flag, missing and short secret without echoing it', () => {
    expect(() => readAdmissionGate({ WAITING_ROOM_ENABLED: '1' })).toThrow(/WAITING_ROOM_ENABLED/);
    expect(() => readAdmissionGate({ WAITING_ROOM_ENABLED: 'true' })).toThrow(/ADMISSION_SECRET/);
    expect(() => readAdmissionGate({ WAITING_ROOM_ENABLED: 'true', ADMISSION_SECRET: 'shortsecret' })).toThrow(/ADMISSION_SECRET/);
    try { readAdmissionGate({ WAITING_ROOM_ENABLED: 'true', ADMISSION_SECRET: 'shortsecret' }); } catch (e) {
      expect((e as Error).message).not.toContain('shortsecret');
    }
  });
});
