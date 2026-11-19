import { createHash } from 'node:crypto';
import { newId } from '@seatlock/logging';

/** Server-minted hold identity. The wire idempotency key IS the holdId, so it must be scoped: with a client
 *  Idempotency-Key the holdId is derived from performanceId+key (retry -> same holdId -> writer drops the
 *  duplicate; no cross-client/performance collision); without one it is a unique uuidv7. */
export function mintHold(performanceId: string, idempotencyKey: string | undefined): { holdId: string } {
  if (idempotencyKey === undefined) return { holdId: newId() };
  const digest = createHash('sha256').update(`${performanceId}:${idempotencyKey}`).digest('hex');
  return { holdId: `hold-${digest.slice(0, 32)}` };
}
