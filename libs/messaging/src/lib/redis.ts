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
