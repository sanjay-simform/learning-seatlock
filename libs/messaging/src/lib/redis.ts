// The only place this project imports ioredis directly — see
// .claude/rules/architecture.md#invariants (rule 5).

import { Redis } from 'ioredis';

export function createRedisClient(url = process.env['REDIS_URL'] ?? 'redis://localhost:16379'): Redis {
  return new Redis(url);
}

/** Redis key for a performance's live seat map (a Hash: field = seatId, value =
 *  JSON-encoded seat state). See .claude/rules/decisions.md #11. */
export function seatMapRedisKey(performanceId: string): string {
  return `seatmap:${performanceId}`;
}

/** Redis key for an order's status (a Hash: status, performanceId, holdId, updatedAtMs).
 *  Written by the projector, read by api-gateway. */
export function orderRedisKey(orderId: string): string {
  return `order:${orderId}`;
}

/** Orders refunded for a performance (a Set of orderIds; gate scanners reject their tickets). */
export function orderRevokedRedisKey(performanceId: string): string {
  return `order:perf:${performanceId}:revoked`;
}

/** Waiting-room queue (a ZSet: member = ticketId, score = seq; WAITING tickets only). */
export function waitingRoomQueueKey(performanceId: string): string {
  return `wr:${performanceId}:queue`;
}

/** Waiting-room ticket (a Hash: status, seq, joinedAtMs | admittedUntilMs). */
export function waitingRoomTicketKey(performanceId: string, ticketId: string): string {
  return `wr:ticket:${performanceId}:${ticketId}`;
}

/** Gate scans of a performance (a Hash: field `gateId#deviceSeq` -> outcome, audit + rejection counts). */
export function gateScansKey(performanceId: string): string {
  return `gate:${performanceId}:scans`;
}

/** Accepted entries of one ticket (a Hash: field `gateId#deviceSeq` -> scannedAtMs, min wins). */
export function gateTicketKey(performanceId: string, ticketId: string): string {
  return `gate:${performanceId}:ticket:${ticketId}`;
}

/** Tickets with more than one accepted entry (a Set of ticketIds). */
export function gateDuplicatesKey(performanceId: string): string {
  return `gate:${performanceId}:duplicates`;
}

/** Tickets with at least one accepted entry (a Set of ticketIds). */
export function gateEnteredKey(performanceId: string): string {
  return `gate:${performanceId}:entered`;
}
