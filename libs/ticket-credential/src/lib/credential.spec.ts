import { generateKeyPairSync, sign } from 'node:crypto';
import { describe, expect, it } from 'vitest';
import { signTicket, verifyTicket } from './credential.js';

const pem = () => {
  const { privateKey, publicKey } = generateKeyPairSync('ed25519');
  return {
    priv: privateKey.export({ type: 'pkcs8', format: 'pem' }).toString(),
    pub: publicKey.export({ type: 'spki', format: 'pem' }).toString(),
  };
};
const k = pem();

describe('ticket credential', () => {
  const cred = signTicket(k.priv, 'perf-1', 'tkt-1');

  it('round-trips ids', () => {
    expect(cred.startsWith('v1.')).toBe(true);
    expect(verifyTicket(k.pub, cred)).toEqual({ performanceId: 'perf-1', ticketId: 'tkt-1' });
  });

  it('rejects tampering and garbage without throwing', () => {
    const [v, p, s] = cred.split('.') as [string, string, string];
    const sig = Buffer.from(s, 'base64url');
    sig[0] = (sig[0] ?? 0) ^ 1;
    const other = signTicket(k.priv, 'perf-2', 'tkt-1').split('.')[1];
    const bad = [
      `${v}.${p}.${sig.toString('base64url')}`,
      `${v}.${other}.${s}`,
      cred.slice(0, -5),
      'x'.repeat(10_000),
      '',
      'v1.!!!.???',
      'v2.' + cred.slice(3),
    ];
    for (const b of bad) expect(verifyTicket(k.pub, b)).toBeUndefined();
    expect(verifyTicket(pem().pub, cred)).toBeUndefined();
    expect(verifyTicket('not a pem', cred)).toBeUndefined();
  });

  it('refuses ids containing |', () => {
    expect(() => signTicket(k.priv, 'a|b', 't')).toThrow();
    expect(() => signTicket(k.priv, 'a', 't|1')).toThrow();
  });

  it('rejects a validly signed payload that is not perf|ticket', () => {
    const forge = (payload: string) => {
      const body = Buffer.from(payload).toString('base64url');
      const sig = sign(null, Buffer.from(`v1.${body}`), k.priv).toString('base64url');
      return `v1.${body}.${sig}`;
    };
    expect(verifyTicket(k.pub, forge('a|b'))).toEqual({ performanceId: 'a', ticketId: 'b' });
    expect(verifyTicket(k.pub, forge('a|b|c'))).toBeUndefined();
    expect(verifyTicket(k.pub, forge('ab'))).toBeUndefined();
    expect(verifyTicket(k.pub, forge('|b'))).toBeUndefined();
  });
});
