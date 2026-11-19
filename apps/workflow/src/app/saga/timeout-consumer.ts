import type { Envelope } from '@seatlock/contracts';
import { decodeSagaCommand, type SagaCommand } from '@seatlock/checkout-codec';

const MIN_TIMEOUT_MS = 100;
const MAX_TIMEOUT_MS = 600_000;

/** PAYMENT_TIMEOUT_MS: how long a charge attempt may go unanswered (default 10s). */
export function readPaymentTimeoutMs(raw = process.env['PAYMENT_TIMEOUT_MS'] ?? '10000'): number {
  const ms = Number(raw);
  if (!Number.isInteger(ms) || ms < MIN_TIMEOUT_MS || ms > MAX_TIMEOUT_MS) {
    throw new Error(`PAYMENT_TIMEOUT_MS must be an integer in ${MIN_TIMEOUT_MS}..${MAX_TIMEOUT_MS}, got "${raw}"`);
  }
  return ms;
}

/** q.payment.timeout -> PaymentTimeoutElapsed on saga-commands.v1. A stale timer (later attempt,
 *  order concluded) is ignored by decide, so no filtering here. */
export function createTimeoutHandler(sendSagaCommand: (cmd: SagaCommand) => Promise<void>): (envelope: Envelope) => Promise<void> {
  return async (envelope) => {
    const cmd = decodeSagaCommand(envelope);
    if (cmd?.type !== 'PaymentTimeoutElapsed') throw new Error(`unexpected message type on payment.timeout: ${envelope.type}`);
    await sendSagaCommand(cmd);
  };
}
