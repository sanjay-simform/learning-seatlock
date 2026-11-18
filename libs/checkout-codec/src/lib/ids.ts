// Single source of the PSP-facing ids derived from an order (saga.proto RefundTask doc).
import type { RefundReason } from '@seatlock/domain';

// Record<RefundReason, true>: a new domain reason is a compile error here until listed.
const REFUND_REASON_SET: Record<RefundReason, true> = {
  PAYMENT_UNKNOWN: true,
  HOLD_LOST: true,
  PERFORMANCE_CANCELLED: true,
  LATE_PAYMENT: true,
};

export function paymentIdFor(orderId: string): string {
  return orderId;
}

/** PSP refund idempotency key: one refund per (order, reason). */
export function refundIdFor(orderId: string, reason: RefundReason): string {
  return `${orderId}:refund:${reason}`;
}

export function isRefundReason(value: string): value is RefundReason {
  return Object.hasOwn(REFUND_REASON_SET, value);
}

/** Thrown on a wire value the saga would otherwise ignore forever (proto3 decodes missing as ""). */
export class SagaCodecError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SagaCodecError';
  }
}
