// SagaEvent <-> protobuf for seatlock.saga.v1. paymentId/refundId on the wire are derived from
// orderId (+ reason) via ids.ts, never carried in the domain event.

import { create } from '@bufbuild/protobuf';
import {
  CheckoutStartedSchema,
  ConfirmRequestedSchema,
  OrderConfirmedSchema,
  OrderFailedSchema,
  OrderRefundedSchema,
  PaymentFailedSchema,
  PaymentRequestedSchema,
  PaymentSucceededSchema,
  PaymentUnknownSchema,
  RefundRequestedSchema,
  RefundStuckSchema,
  type Envelope,
} from '@seatlock/contracts';
import type { SagaEvent } from '@seatlock/domain';
import { packEnvelope, unpackPayload, type EnvelopeMeta, type PackedEnvelope } from '@seatlock/messaging';
import { isRefundReason, paymentIdFor, refundIdFor, SagaCodecError } from './ids.js';

export function encodeSagaEvent(event: SagaEvent, meta: EnvelopeMeta): PackedEnvelope {
  const ref = { orderId: event.orderId, performanceId: event.performanceId };
  switch (event.type) {
    case 'CheckoutStarted':
      return packEnvelope(
        CheckoutStartedSchema,
        create(CheckoutStartedSchema, {
          ...ref,
          holdId: event.holdId,
          paymentToken: event.paymentToken,
          amountCents: BigInt(event.amountCents),
        }),
        meta,
      );
    case 'PaymentRequested':
      return packEnvelope(
        PaymentRequestedSchema,
        create(PaymentRequestedSchema, { ...ref, paymentId: paymentIdFor(event.orderId), attempt: event.attempt }),
        meta,
      );
    case 'PaymentSucceeded':
      return packEnvelope(PaymentSucceededSchema, create(PaymentSucceededSchema, { ...ref, paymentId: paymentIdFor(event.orderId) }), meta);
    case 'PaymentFailed':
      return packEnvelope(PaymentFailedSchema, create(PaymentFailedSchema, { ...ref, reason: event.reason }), meta);
    case 'PaymentUnknown':
      return packEnvelope(PaymentUnknownSchema, create(PaymentUnknownSchema, ref), meta);
    case 'ConfirmRequested':
      return packEnvelope(ConfirmRequestedSchema, create(ConfirmRequestedSchema, { ...ref, holdId: event.holdId }), meta);
    case 'OrderConfirmed':
      return packEnvelope(OrderConfirmedSchema, create(OrderConfirmedSchema, { ...ref, seatIds: [...event.seatIds] }), meta);
    case 'RefundRequested':
      return packEnvelope(
        RefundRequestedSchema,
        create(RefundRequestedSchema, { ...ref, refundId: refundIdFor(event.orderId, event.reason), reason: event.reason }),
        meta,
      );
    case 'OrderRefunded':
      // refund_id: the refund that completed is the latest RefundRequested; the event does not
      // carry its reason, so the wire field is left empty (consumers use orderId).
      return packEnvelope(OrderRefundedSchema, create(OrderRefundedSchema, ref), meta);
    case 'RefundStuck':
      return packEnvelope(RefundStuckSchema, create(RefundStuckSchema, ref), meta);
    case 'OrderFailed':
      return packEnvelope(OrderFailedSchema, create(OrderFailedSchema, { ...ref, reason: event.reason }), meta);
  }
}

/** undefined ONLY for an unknown envelope type (forward compat). THROWS SagaCodecError when a known
 *  type carries an unrecognized reason: the saga restores by replaying saga.v1, and silently
 *  dropping e.g. a RefundRequested would leave the order never REFUNDING (money stuck). */
export function decodeSagaEvent(envelope: Envelope): SagaEvent | undefined {
  switch (envelope.type) {
    case CheckoutStartedSchema.typeName: {
      const m = unpackPayload(envelope, CheckoutStartedSchema);
      return {
        type: 'CheckoutStarted',
        orderId: m.orderId,
        performanceId: m.performanceId,
        holdId: m.holdId,
        paymentToken: m.paymentToken,
        amountCents: Number(m.amountCents),
      };
    }
    case PaymentRequestedSchema.typeName: {
      const m = unpackPayload(envelope, PaymentRequestedSchema);
      return { type: 'PaymentRequested', orderId: m.orderId, performanceId: m.performanceId, attempt: m.attempt };
    }
    case PaymentSucceededSchema.typeName: {
      const m = unpackPayload(envelope, PaymentSucceededSchema);
      return { type: 'PaymentSucceeded', orderId: m.orderId, performanceId: m.performanceId };
    }
    case PaymentFailedSchema.typeName: {
      const m = unpackPayload(envelope, PaymentFailedSchema);
      if (m.reason !== 'DECLINED') throw new SagaCodecError(`PaymentFailed for order ${m.orderId}: unknown reason "${m.reason}"`);
      return { type: 'PaymentFailed', orderId: m.orderId, performanceId: m.performanceId, reason: m.reason };
    }
    case PaymentUnknownSchema.typeName: {
      const m = unpackPayload(envelope, PaymentUnknownSchema);
      return { type: 'PaymentUnknown', orderId: m.orderId, performanceId: m.performanceId };
    }
    case ConfirmRequestedSchema.typeName: {
      const m = unpackPayload(envelope, ConfirmRequestedSchema);
      return { type: 'ConfirmRequested', orderId: m.orderId, performanceId: m.performanceId, holdId: m.holdId };
    }
    case OrderConfirmedSchema.typeName: {
      const m = unpackPayload(envelope, OrderConfirmedSchema);
      return { type: 'OrderConfirmed', orderId: m.orderId, performanceId: m.performanceId, seatIds: m.seatIds };
    }
    case RefundRequestedSchema.typeName: {
      const m = unpackPayload(envelope, RefundRequestedSchema);
      if (!isRefundReason(m.reason)) throw new SagaCodecError(`RefundRequested for order ${m.orderId}: unknown reason "${m.reason}"`);
      return { type: 'RefundRequested', orderId: m.orderId, performanceId: m.performanceId, reason: m.reason };
    }
    case OrderRefundedSchema.typeName: {
      const m = unpackPayload(envelope, OrderRefundedSchema);
      return { type: 'OrderRefunded', orderId: m.orderId, performanceId: m.performanceId };
    }
    case RefundStuckSchema.typeName: {
      const m = unpackPayload(envelope, RefundStuckSchema);
      return { type: 'RefundStuck', orderId: m.orderId, performanceId: m.performanceId };
    }
    case OrderFailedSchema.typeName: {
      const m = unpackPayload(envelope, OrderFailedSchema);
      if (m.reason !== 'DECLINED' && m.reason !== 'NOT_CHARGED') {
        throw new SagaCodecError(`OrderFailed for order ${m.orderId}: unknown reason "${m.reason}"`);
      }
      return { type: 'OrderFailed', orderId: m.orderId, performanceId: m.performanceId, reason: m.reason };
    }
    default:
      return undefined;
  }
}
