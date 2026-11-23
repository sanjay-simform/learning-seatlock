// Order read model: saga facts (seatlock.saga.v1) -> Redis hash `order:<orderId>`, consumed on its
// own group (seatlock.projector.orders-redis) so it can be dropped and rebuilt independently.
//
// DESIGN: a plain in-order upsert, deliberately NO rank/regression guard. saga.v1 is keyed by
// performanceId and so totally ordered per partition, and the group replays in order, so rebuild
// from zero converges; redelivery re-applies the same fact -> same status (idempotent).
// updatedAtMs = the envelope's occurredAtMs (never wall clock), so a rebuild is byte-identical.
// A guard table would be a parallel guess at the checkout machine's lifecycle (e.g. FAILED ->
// PAID -> REFUNDING is legitimate for a late payment); the log order IS the authority.
// Only an out-of-order feed would break this, and a single partition never produces one.
// The hash may transiently reflect a PARTIAL saga decision group (only divergent case: PaymentSucceeded
// without its RefundRequested LATE_PAYMENT) until the saga host re-decides the input.

import type { SagaEvent } from '@seatlock/domain';
import type { Message, Redis } from '@seatlock/messaging';
import { orderRedisKey, orderRevokedRedisKey, unpackEnvelope } from '@seatlock/messaging';
import { decodeSagaEvent } from '@seatlock/checkout-codec';
import { createLogger, runWithCorrelation } from '@seatlock/logging';

const log = createLogger({ service: 'projector-orders' });

/** Hash fields to write for a fact, or undefined when it changes no status. */
export function orderFields(event: SagaEvent, occurredAtMs: number): Record<string, string> | undefined {
  const updatedAtMs = String(occurredAtMs);
  switch (event.type) {
    case 'CheckoutStarted':
      return { status: 'PENDING_PAYMENT', performanceId: event.performanceId, holdId: event.holdId, updatedAtMs };
    case 'PaymentSucceeded':
    case 'ConfirmRequested':
      return { status: 'PAID', updatedAtMs };
    case 'OrderConfirmed':
      return { status: 'CONFIRMED', seatIds: JSON.stringify(event.seatIds), updatedAtMs };
    case 'PaymentFailed':
      return { status: 'PAYMENT_FAILED', updatedAtMs };
    case 'RefundRequested':
      return { status: 'REFUNDING', updatedAtMs };
    case 'OrderRefunded':
      return { status: 'REFUNDED', updatedAtMs };
    case 'RefundStuck':
      return { status: 'REFUND_STUCK', updatedAtMs };
    case 'OrderFailed':
      // A decline is always preceded by PaymentFailed (same decision), which already set the
      // more specific PAYMENT_FAILED -- mirrors the domain's apply().
      return event.reason === 'DECLINED' ? undefined : { status: 'FAILED', updatedAtMs };
    case 'PaymentRequested':
    case 'PaymentUnknown':
      return undefined;
  }
}

export function createOrdersProjectionHandler(redis: Redis): (message: Message) => Promise<void> {
  return async (message) => {
    if (!message.value) {
      log.warn({ offset: message.offset }, 'message with no value, skipping');
      return;
    }
    const envelope = unpackEnvelope(message.value);
    const event = decodeSagaEvent(envelope); // throws SagaCodecError on a bad known type: loud, not skipped
    if (!event) {
      log.warn({ type: envelope.type }, 'unrecognized saga event type, skipping');
      return;
    }
    await runWithCorrelation({ correlationId: envelope.correlationId, causationId: envelope.eventId }, async () => {
      const fields = orderFields(event, Number(envelope.occurredAtMs));
      if (fields) await redis.hset(orderRedisKey(event.orderId), fields);
      // OrderRef carries performanceId, so no order lookup is needed. SADD is idempotent.
      if (event.type === 'OrderRefunded') await redis.sadd(orderRevokedRedisKey(event.performanceId), event.orderId);
      log.info({ eventType: event.type, orderId: event.orderId }, 'projected (orders)');
    });
  };
}
