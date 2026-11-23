import { sign, verify } from 'node:crypto';

// Offline-verifiable ticket credential: v1.<b64url(performanceId|ticketId)>.<b64url(ed25519 sig)>.
// The signature covers the "v1.<payload>" prefix. verifyTicket never throws.

const MAX_LENGTH = 300;

export interface TicketClaims {
  performanceId: string;
  ticketId: string;
}

export function signTicket(privateKeyPem: string, performanceId: string, ticketId: string): string {
  if (!performanceId || !ticketId || performanceId.includes('|') || ticketId.includes('|')) {
    throw new Error('ids must be non-empty and must not contain "|"');
  }
  const head = `v1.${Buffer.from(`${performanceId}|${ticketId}`).toString('base64url')}`;
  const sig = sign(null, Buffer.from(head), privateKeyPem).toString('base64url');
  return `${head}.${sig}`;
}

export function verifyTicket(publicKeyPem: string, credential: string): TicketClaims | undefined {
  try {
    if (typeof credential !== 'string' || credential.length > MAX_LENGTH) return undefined;
    const parts = credential.split('.');
    if (parts.length !== 3 || parts[0] !== 'v1') return undefined;
    const [version, body, sig] = parts as [string, string, string];
    if (!verify(null, Buffer.from(`${version}.${body}`), publicKeyPem, Buffer.from(sig, 'base64url'))) {
      return undefined;
    }
    const ids = Buffer.from(body, 'base64url').toString().split('|');
    const [performanceId, ticketId] = ids;
    if (ids.length !== 2 || !performanceId || !ticketId) return undefined;
    return { performanceId, ticketId };
  } catch {
    return undefined;
  }
}
