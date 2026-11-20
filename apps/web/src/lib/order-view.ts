import type { OrderStatus } from '@/lib/api';

export type StepState = 'done' | 'active' | 'todo' | 'failed';
export interface OrderView {
  readonly tone: 'progress' | 'success' | 'failure' | 'warning';
  readonly headline: string;
  readonly detail: string;
  readonly steps: readonly { label: string; state: StepState }[];
  readonly final: boolean;
}

const step = (label: string, state: StepState) => ({ label, state });

/** Maps the saga's order status onto a customer-readable tracker. Pure, so it is unit-tested. */
export function describeOrder(status: OrderStatus): OrderView {
  switch (status) {
    case 'PENDING_PAYMENT':
      return { tone: 'progress', final: false, headline: 'Processing your payment', detail: 'Talking to the payment provider. A slow or failed attempt is retried automatically.',
        steps: [step('Payment', 'active'), step('Seats confirmed', 'todo'), step('Booked', 'todo')] };
    case 'PAID':
      return { tone: 'progress', final: false, headline: 'Payment received', detail: 'Locking your seats in for good.',
        steps: [step('Payment', 'done'), step('Seats confirmed', 'active'), step('Booked', 'todo')] };
    case 'CONFIRMED':
      return { tone: 'success', final: true, headline: "You're going!", detail: 'Payment taken and seats are yours. See you at the show.',
        steps: [step('Payment', 'done'), step('Seats confirmed', 'done'), step('Booked', 'done')] };
    case 'PAYMENT_FAILED':
      return { tone: 'failure', final: true, headline: 'Payment failed', detail: 'Your card was not charged. Your seats are released when the hold ends; you can try again with another card.',
        steps: [step('Payment', 'failed'), step('Seats confirmed', 'todo'), step('Booked', 'todo')] };
    case 'REFUNDING':
      return { tone: 'warning', final: false, headline: 'Refund in progress', detail: 'We could not complete this booking (seats lost, payment unsure, or the show changed). Your money is being returned.',
        steps: [step('Payment', 'done'), step('Seats confirmed', 'failed'), step('Refund', 'active')] };
    case 'REFUNDED':
      return { tone: 'warning', final: true, headline: 'Refunded', detail: 'This booking did not go through and your payment was returned in full.',
        steps: [step('Payment', 'done'), step('Seats confirmed', 'failed'), step('Refund', 'done')] };
    case 'REFUND_STUCK':
      return { tone: 'failure', final: true, headline: 'Refund needs attention', detail: 'The refund could not be completed automatically. It is queued for manual follow-up (see Ops → dead-letter queue).',
        steps: [step('Payment', 'done'), step('Seats confirmed', 'failed'), step('Refund', 'failed')] };
    case 'FAILED':
      return { tone: 'failure', final: true, headline: 'Booking failed', detail: 'The booking could not be completed and you were not charged.',
        steps: [step('Payment', 'failed'), step('Seats confirmed', 'todo'), step('Booked', 'todo')] };
  }
}
