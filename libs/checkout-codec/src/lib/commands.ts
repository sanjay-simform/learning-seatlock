// Saga inputs <-> protobuf for seatlock.saga-commands.v1. The domain's result/timeout inputs carry
// no performanceId (the machine looks the order up); the wire needs it as the partition key.

import { create } from '@bufbuild/protobuf';
import {
  PaymentResultSchema,
  PaymentTimeoutElapsedSchema,
  RefundGaveUpSchema,
  RefundResultSchema,
  StartCheckoutSchema,
  type Envelope,
} from '@seatlock/contracts';
import type { PaymentResult, PaymentTimeoutElapsed, RefundGaveUp, RefundResult, StartCheckout } from '@seatlock/domain';
import { packEnvelope, unpackPayload, type EnvelopeMeta, type PackedEnvelope } from '@seatlock/messaging';
import { isRefundReason, paymentIdFor, refundIdFor, SagaCodecError } from './ids.js';

type WithPerf<T> = T & { readonly performanceId: string };

export type SagaCommand =
  | StartCheckout
  | WithPerf<PaymentResult>
  | WithPerf<RefundResult>
  | WithPerf<PaymentTimeoutElapsed>
  | WithPerf<RefundGaveUp>;

export function encodeSagaCommand(input: SagaCommand, meta: EnvelopeMeta): PackedEnvelope {
  switch (input.type) {
    case 'StartCheckout':
      return packEnvelope(
        StartCheckoutSchema,
        create(StartCheckoutSchema, {
          orderId: input.orderId,
          performanceId: input.performanceId,
          holdId: input.holdId,
          paymentToken: input.paymentToken,
          amountCents: BigInt(input.amountCents),
        }),
        meta,
      );
    case 'PaymentResult':
      return packEnvelope(
        PaymentResultSchema,
        create(PaymentResultSchema, {
          orderId: input.orderId,
          performanceId: input.performanceId,
          paymentId: paymentIdFor(input.orderId),
          outcome: input.outcome,
        }),
        meta,
      );
    case 'RefundResult':
      return packEnvelope(
        RefundResultSchema,
        create(RefundResultSchema, {
          orderId: input.orderId,
          performanceId: input.performanceId,
          refundId: refundIdFor(input.orderId, input.reason),
          outcome: input.outcome,
          reason: input.reason,
        }),
        meta,
      );
    case 'PaymentTimeoutElapsed':
      return packEnvelope(
        PaymentTimeoutElapsedSchema,
        create(PaymentTimeoutElapsedSchema, {
          orderId: input.orderId,
          performanceId: input.performanceId,
          attempt: input.attempt,
        }),
        meta,
      );
    case 'RefundGaveUp':
      return packEnvelope(
        RefundGaveUpSchema,
        create(RefundGaveUpSchema, { orderId: input.orderId, performanceId: input.performanceId, reason: input.reason }),
        meta,
      );
  }
}

/** undefined for an unknown envelope type. THROWS SagaCodecError on an unknown/empty outcome or
 *  refund reason: proto3 decodes a missing string as "", which the saga would ignore forever. */
export function decodeSagaCommand(envelope: Envelope): SagaCommand | undefined {
  switch (envelope.type) {
    case StartCheckoutSchema.typeName: {
      const m = unpackPayload(envelope, StartCheckoutSchema);
      return {
        type: 'StartCheckout',
        orderId: m.orderId,
        performanceId: m.performanceId,
        holdId: m.holdId,
        paymentToken: m.paymentToken,
        amountCents: Number(m.amountCents),
      };
    }
    case PaymentResultSchema.typeName: {
      const m = unpackPayload(envelope, PaymentResultSchema);
      if (m.outcome !== 'SUCCEEDED' && m.outcome !== 'DECLINED') {
        throw new SagaCodecError(`PaymentResult for order ${m.orderId}: unknown outcome "${m.outcome}"`);
      }
      return { type: 'PaymentResult', orderId: m.orderId, performanceId: m.performanceId, outcome: m.outcome };
    }
    case RefundResultSchema.typeName: {
      const m = unpackPayload(envelope, RefundResultSchema);
      if (m.outcome !== 'SUCCEEDED' && m.outcome !== 'NOT_CHARGED') {
        throw new SagaCodecError(`RefundResult for order ${m.orderId}: unknown outcome "${m.outcome}"`);
      }
      if (!isRefundReason(m.reason)) {
        throw new SagaCodecError(`RefundResult for order ${m.orderId}: unknown reason "${m.reason}"`);
      }
      return { type: 'RefundResult', orderId: m.orderId, performanceId: m.performanceId, outcome: m.outcome, reason: m.reason };
    }
    case PaymentTimeoutElapsedSchema.typeName: {
      const m = unpackPayload(envelope, PaymentTimeoutElapsedSchema);
      return { type: 'PaymentTimeoutElapsed', orderId: m.orderId, performanceId: m.performanceId, attempt: m.attempt };
    }
    case RefundGaveUpSchema.typeName: {
      const m = unpackPayload(envelope, RefundGaveUpSchema);
      if (!isRefundReason(m.reason)) {
        throw new SagaCodecError(`RefundGaveUp for order ${m.orderId}: unknown reason "${m.reason}"`);
      }
      return { type: 'RefundGaveUp', orderId: m.orderId, performanceId: m.performanceId, reason: m.reason };
    }
    default:
      return undefined;
  }
}
