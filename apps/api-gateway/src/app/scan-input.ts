import { BadRequestException } from '@nestjs/common';
import type { ScanOutcomeName, TicketScannedFact } from '@seatlock/domain';
import { SAFE_ID } from './safe-id.pipe.js';

export const MAX_SCANS_PER_SYNC = 500;
export const MAX_SCAN_SKEW_MS = 30 * 24 * 60 * 60 * 1000;

const DEVICE_OUTCOMES: ReadonlySet<string> = new Set<ScanOutcomeName>([
  'ACCEPTED', 'REJECTED_INVALID', 'REJECTED_REVOKED', 'REJECTED_DUPLICATE_LOCAL',
]);

/** `${orderId}:${seatId}`: exactly two SAFE_ID parts (so <= 129 chars, no `::`). */
export function isTicketId(v: unknown): v is string {
  if (typeof v !== 'string') return false;
  const parts = v.split(':');
  return parts.length === 2 && SAFE_ID.test(parts[0] ?? '') && SAFE_ID.test(parts[1] ?? '');
}

/** Ticket id for a scan entry. REJECTED_INVALID carries '' from the device (its payload is untrusted) and gets a
 *  synthetic id; every other outcome needs a real one. undefined = invalid. */
export function ticketIdForScan(outcome: string, ticketId: unknown, gateId: string, deviceSeq: number): string | undefined {
  if (outcome === 'REJECTED_INVALID') return ticketId === '' ? `invalid:${gateId}-${deviceSeq}` : undefined;
  return isTicketId(ticketId) ? ticketId : undefined;
}

const isInt = (v: unknown): v is number => typeof v === 'number' && Number.isSafeInteger(v);

/** Whole-batch validation: returns every fact or throws 400 (nothing may be produced on a throw). */
export function parseSyncBody(gateId: string, body: unknown, nowMs: number): { performanceId: string; facts: TicketScannedFact[] } {
  const bad = (m: string): never => { throw new BadRequestException(m); };
  if (typeof body !== 'object' || body === null) return bad('body must be an object');
  const { performanceId, scans } = body as Record<string, unknown>;
  if (typeof performanceId !== 'string' || !SAFE_ID.test(performanceId)) return bad('invalid performanceId');
  if (!Array.isArray(scans) || scans.length < 1 || scans.length > MAX_SCANS_PER_SYNC) {
    return bad(`scans must be an array of 1..${MAX_SCANS_PER_SYNC}`);
  }
  const facts = scans.map((raw: unknown, i): TicketScannedFact => {
    if (typeof raw !== 'object' || raw === null) return bad(`scans[${i}] must be an object`);
    const s = raw as Record<string, unknown>;
    if (!isInt(s['deviceSeq']) || s['deviceSeq'] < 1) return bad(`scans[${i}].deviceSeq must be an integer >= 1`);
    if (!isInt(s['scannedAtMs']) || Math.abs(s['scannedAtMs'] - nowMs) > MAX_SCAN_SKEW_MS) {
      return bad(`scans[${i}].scannedAtMs must be an integer within 30 days of now`);
    }
    const outcome = s['outcome'];
    if (typeof outcome !== 'string' || !DEVICE_OUTCOMES.has(outcome)) return bad(`scans[${i}].outcome invalid`);
    const ticketId = ticketIdForScan(outcome, s['ticketId'], gateId, s['deviceSeq']);
    if (ticketId === undefined) return bad(`scans[${i}].ticketId invalid for outcome ${outcome}`);
    return { performanceId, ticketId, gateId, deviceSeq: s['deviceSeq'], scannedAtMs: s['scannedAtMs'], outcome: outcome as ScanOutcomeName };
  });
  return { performanceId, facts };
}
