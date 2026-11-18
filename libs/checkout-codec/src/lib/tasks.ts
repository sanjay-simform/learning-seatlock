// PSP work-queue tasks (RabbitMQ payment.charge / payment.refund). Domain-side shape is what the
// host builds from a ChargeEffect/RefundEffect; ids are derived via ids.ts.

import { create } from '@bufbuild/protobuf';
import { ChargeTaskSchema, RefundTaskSchema, type Envelope } from '@seatlock/contracts';
import type { RefundReason } from '@seatlock/domain';
import { packEnvelope, unpackPayload, type EnvelopeMeta, type PackedEnvelope } from '@seatlock/messaging';
import { isRefundReason, paymentIdFor, refundIdFor, SagaCodecError } from './ids.js';

export interface ChargeTask {
  readonly orderId: string;
  readonly performanceId: string;
  readonly paymentToken: string;
  readonly amountCents: number;
}

export interface RefundTask {
  readonly orderId: string;
  readonly performanceId: string;
  readonly reason: RefundReason;
}

export function encodeChargeTask(task: ChargeTask, meta: EnvelopeMeta): PackedEnvelope {
  return packEnvelope(
    ChargeTaskSchema,
    create(ChargeTaskSchema, {
      orderId: task.orderId,
      performanceId: task.performanceId,
      paymentId: paymentIdFor(task.orderId),
      paymentToken: task.paymentToken,
      amountCents: BigInt(task.amountCents),
    }),
    meta,
  );
}

export function decodeChargeTask(envelope: Envelope): ChargeTask | undefined {
  if (envelope.type !== ChargeTaskSchema.typeName) return undefined;
  const m = unpackPayload(envelope, ChargeTaskSchema);
  return { orderId: m.orderId, performanceId: m.performanceId, paymentToken: m.paymentToken, amountCents: Number(m.amountCents) };
}

export function encodeRefundTask(task: RefundTask, meta: EnvelopeMeta): PackedEnvelope {
  return packEnvelope(
    RefundTaskSchema,
    create(RefundTaskSchema, {
      orderId: task.orderId,
      performanceId: task.performanceId,
      refundId: refundIdFor(task.orderId, task.reason),
      paymentId: paymentIdFor(task.orderId),
      reason: task.reason,
    }),
    meta,
  );
}

/** Throws SagaCodecError on an unknown/empty reason (the PSP echoes it into RefundResult). */
export function decodeRefundTask(envelope: Envelope): RefundTask | undefined {
  if (envelope.type !== RefundTaskSchema.typeName) return undefined;
  const m = unpackPayload(envelope, RefundTaskSchema);
  if (!isRefundReason(m.reason)) throw new SagaCodecError(`RefundTask for order ${m.orderId}: unknown reason "${m.reason}"`);
  return { orderId: m.orderId, performanceId: m.performanceId, reason: m.reason };
}
