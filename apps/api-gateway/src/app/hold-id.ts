import { createHash } from 'node:crypto';
import { newId } from '@seatlock/logging';

/** Server-minted hold identity. With a client Idempotency-Key the holdId is derived from it, so a
 *  retried request yields the same holdId and seat-writer's idempotency cache drops the duplicate;
 *  without one it is unique (no dedupe). */
export function mintHold(performanceId: string, idempotencyKey: string | undefined): { holdId: string; idempotencyKey: string } {
  if (idempotencyKey === undefined) {
    const holdId = newId();
    return { holdId, idempotencyKey: holdId };
  }
  const digest = createHash('sha256').update(`${performanceId}:${idempotencyKey}`).digest('hex');
  return { holdId: `hold-${digest.slice(0, 32)}`, idempotencyKey };
}
