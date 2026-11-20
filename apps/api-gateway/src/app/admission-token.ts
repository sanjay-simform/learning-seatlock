import { createHmac, timingSafeEqual } from 'node:crypto';

// Token = `${ticketId}.${untilMs}.${hmacSha256Hex}`; hmac covers performanceId so a token is per performance.
const MAX_TOKEN_LENGTH = 300;
const MIN_SECRET_LENGTH = 32;

function mac(secret: string, performanceId: string, ticketId: string, untilMs: number): string {
  return createHmac('sha256', secret).update(`${performanceId}.${ticketId}.${untilMs}`).digest('hex');
}

export function signAdmissionToken(secret: string, performanceId: string, ticketId: string, untilMs: number): string {
  return `${ticketId}.${untilMs}.${mac(secret, performanceId, ticketId, untilMs)}`;
}

/** Never throws: any malformation, expiry (untilMs <= nowMs) or signature mismatch -> false. */
export function verifyAdmissionToken(secret: string, performanceId: string, token: string, nowMs: number): boolean {
  if (typeof token !== 'string' || token.length === 0 || token.length > MAX_TOKEN_LENGTH) return false;
  const parts = token.split('.');
  if (parts.length !== 3) return false;
  const [ticketId, until, sig] = parts as [string, string, string];
  if (ticketId === '' || !/^[0-9]{1,16}$/.test(until) || !/^[0-9a-f]{64}$/.test(sig)) return false;
  const untilMs = Number(until);
  if (untilMs <= nowMs) return false;
  const expected = Buffer.from(mac(secret, performanceId, ticketId, untilMs), 'hex');
  const given = Buffer.from(sig, 'hex');
  return given.length === expected.length && timingSafeEqual(given, expected);
}

export type AdmissionGate = { readonly enabled: false } | { readonly enabled: true; readonly secret: string };

/** Startup validation; error text never echoes the secret. */
export function readAdmissionGate(env: Record<string, string | undefined>): AdmissionGate {
  const flag = env['WAITING_ROOM_ENABLED'] ?? 'false';
  if (flag !== 'true' && flag !== 'false') throw new Error(`WAITING_ROOM_ENABLED must be "true" or "false", got "${flag}"`);
  if (flag === 'false') return { enabled: false };
  const secret = env['ADMISSION_SECRET'];
  if (secret === undefined || secret.length < MIN_SECRET_LENGTH) {
    throw new Error(`ADMISSION_SECRET must be set to at least ${MIN_SECRET_LENGTH} characters when WAITING_ROOM_ENABLED=true`);
  }
  return { enabled: true, secret };
}

export const ADMISSION_GATE = 'ADMISSION_GATE'; // Nest injection token; module provides readAdmissionGate(process.env)
