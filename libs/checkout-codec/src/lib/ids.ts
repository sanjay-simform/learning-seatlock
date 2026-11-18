// Single source of the PSP-facing ids derived from an order (saga.proto RefundTask doc).
import type { RefundReason } from '@seatlock/domain';

export const REFUND_REASONS: readonly RefundReason[] = ['PAYMENT_UNKNOWN', 'HOLD_LOST', 'PERFORMANCE_CANCELLED', 'LATE_PAYMENT'];

export function paymentIdFor(orderId: string): string {
  return orderId;
}

/** PSP refund idempotency key: one refund per (order, reason). */
export function refundIdFor(orderId: string, reason: RefundReason): string {
  return `${orderId}:refund:${reason}`;
}

export function isRefundReason(value: string): value is RefundReason {
  return (REFUND_REASONS as readonly string[]).includes(value);
}

/** Thrown on a wire value the saga would otherwise ignore forever (proto3 decodes missing as ""). */
export class SagaCodecError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SagaCodecError';
  }
}
