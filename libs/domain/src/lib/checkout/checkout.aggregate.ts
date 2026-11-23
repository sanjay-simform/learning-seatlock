// The checkout saga: pure decide/apply over SagaState (orders keyed by orderId). No I/O, no
// clock, no timers — timeouts arrive as PaymentTimeoutElapsed inputs. The host (workflow)
// appends the events, then performs effectsFor(events, stateAfter); on restore it re-emits
// pendingEffects(state). See .claude/rules/event-sourcing.md and the Phase 5 design.

import {
  TERMINAL_ORDER_STATUSES,
  type Effect,
  type Order,
  type RefundReason,
  type SagaEvent,
  type SagaInput,
  type SagaState,
} from './types.js';

export const initialSagaState: SagaState = {};

/** Charge attempts before the outcome is declared unknown (design §Decision 7). */
export const MAX_PAYMENT_ATTEMPTS = 3;

const isTerminal = (order: Order) => TERMINAL_ORDER_STATUSES.includes(order.status);

function refund(orderId: string, order: Order, reason: RefundReason): SagaEvent {
  return { type: 'RefundRequested', orderId, performanceId: order.performanceId, reason };
}

// ponytail: O(orders in partition) scan per seat fact; index by performanceId/holdId if it matters.
function ordersOf(state: SagaState, performanceId: string, holdId?: string): [string, Order][] {
  return Object.entries(state).filter(
    ([, o]) => o.performanceId === performanceId && (holdId === undefined || o.holdId === holdId),
  );
}

export function decide(state: SagaState, input: SagaInput): readonly SagaEvent[] {
  switch (input.type) {
    case 'StartCheckout': {
      if (state[input.orderId]) return [];
      if (ordersOf(state, input.performanceId, input.holdId).some(([, o]) => !isTerminal(o))) return [];
      const { orderId, performanceId } = input;
      return [
        {
          type: 'CheckoutStarted',
          orderId,
          performanceId,
          holdId: input.holdId,
          paymentToken: input.paymentToken,
          amountCents: input.amountCents,
        },
        { type: 'PaymentRequested', orderId, performanceId, attempt: 1 },
      ];
    }

    case 'PaymentResult': {
      const order = state[input.orderId];
      if (!order) return [];
      const ref = { orderId: input.orderId, performanceId: order.performanceId };
      if (input.outcome === 'DECLINED') {
        if (order.status !== 'PENDING_PAYMENT') return [];
        return [
          { type: 'PaymentFailed', ...ref, reason: 'DECLINED' },
          { type: 'OrderFailed', ...ref, reason: 'DECLINED' },
        ];
      }
      if (order.status === 'PENDING_PAYMENT') {
        return [
          { type: 'PaymentSucceeded', ...ref },
          { type: 'ConfirmRequested', ...ref, holdId: order.holdId },
        ];
      }
      if (order.chargeObserved) return [];
      // Late charge on a stuck unknown-outcome refund: observe it and resume THAT refund (same
      // reason -> same refundId, idempotent at the PSP). Back in REFUNDING with chargeObserved, a
      // NOT_CHARGED arriving after this is ignored, so arrival order cannot leak the charge.
      if (order.status === 'REFUND_STUCK' && order.refundReason) {
        return [{ type: 'PaymentSucceeded', ...ref }, refund(input.orderId, order, order.refundReason)];
      }
      // Late success after the order concluded "not charged": the money moved anyway, so
      // record it and refund it. REFUNDED without an observed charge means the unknown-outcome
      // refund found this very charge — not a new one.
      const concludedUncharged =
        order.status === 'FAILED' || order.status === 'PAYMENT_FAILED' || order.status === 'REFUNDING';
      if (!concludedUncharged) return [];
      return [{ type: 'PaymentSucceeded', ...ref }, refund(input.orderId, order, 'LATE_PAYMENT')];
    }

    case 'PaymentTimeoutElapsed': {
      const order = state[input.orderId];
      if (!order || order.status !== 'PENDING_PAYMENT' || input.attempt !== order.attempt) return [];
      const ref = { orderId: input.orderId, performanceId: order.performanceId };
      if (input.attempt < MAX_PAYMENT_ATTEMPTS) {
        return [{ type: 'PaymentRequested', ...ref, attempt: input.attempt + 1 }];
      }
      return [{ type: 'PaymentUnknown', ...ref }, refund(input.orderId, order, 'PAYMENT_UNKNOWN')];
    }

    case 'RefundResult': {
      const order = state[input.orderId];
      // Only the result of the refund currently owed counts: a stale/redelivered result of an
      // earlier refund (e.g. PAYMENT_UNKNOWN, superseded by LATE_PAYMENT) is ignored.
      if (!order || input.reason !== order.refundReason) return [];
      const ref = { orderId: input.orderId, performanceId: order.performanceId };
      // A refund that reached the PSP is a fact: it resolves a stuck refund too (DLQ requeue).
      if (input.outcome === 'SUCCEEDED' && (order.status === 'REFUNDING' || order.status === 'REFUND_STUCK')) {
        return [{ type: 'OrderRefunded', ...ref }];
      }
      if (order.status !== 'REFUNDING' && order.status !== 'REFUND_STUCK') return [];
      // NOT_CHARGED never concludes an order we saw charged: it stays REFUNDING/REFUND_STUCK
      // rather than leak the money. Only an unobserved charge (PAYMENT_UNKNOWN) fails — from
      // REFUND_STUCK too (requeued refund), so a charge landing later hits the FAILED late-success
      // branch and is refunded instead of being swallowed by REFUND_STUCK.
      if (order.chargeObserved) return [];
      return [{ type: 'OrderFailed', ...ref, reason: 'NOT_CHARGED' }];
    }

    case 'RefundGaveUp': {
      const order = state[input.orderId];
      // A stale dead letter (e.g. the superseded PAYMENT_UNKNOWN refund) must not mark the refund
      // currently owed stuck: REFUND_STUCK owes nothing on restore, so that refund would be lost.
      if (!order || order.status !== 'REFUNDING' || input.reason !== order.refundReason) return [];
      return [{ type: 'RefundStuck', orderId: input.orderId, performanceId: order.performanceId }];
    }

    case 'ReservationConfirmed':
      return ordersOf(state, input.performanceId, input.holdId)
        .filter(([, o]) => o.status === 'PAID')
        .map(([orderId]) => ({ type: 'OrderConfirmed', orderId, performanceId: input.performanceId, seatIds: input.seatIds }));

    case 'HoldConfirmRejected':
      return ordersOf(state, input.performanceId, input.holdId)
        .filter(([, o]) => o.status === 'PAID')
        .map(([orderId, o]) => refund(orderId, o, 'HOLD_LOST'));

    // PENDING_PAYMENT orders get nothing now: if their payment later succeeds, the confirm is
    // rejected (seats CANCELLED) and the HOLD_LOST path refunds them.
    case 'PerformanceCancelled':
      return ordersOf(state, input.performanceId)
        .filter(([, o]) => o.status === 'PAID' || o.status === 'CONFIRMED')
        .map(([orderId, o]) => refund(orderId, o, 'PERFORMANCE_CANCELLED'));

    case 'HoldExpired':
      return []; // informational: a paid order's confirm will be rejected and refunded
  }
}

/** Total: never throws; an event for an unknown order (other than CheckoutStarted) is ignored. */
export function apply(state: SagaState, event: SagaEvent): SagaState {
  if (event.type === 'CheckoutStarted') {
    return {
      ...state,
      [event.orderId]: {
        status: 'PENDING_PAYMENT',
        performanceId: event.performanceId,
        holdId: event.holdId,
        paymentToken: event.paymentToken,
        amountCents: event.amountCents,
        attempt: 0,
        chargeObserved: false,
      },
    };
  }
  const order = state[event.orderId];
  if (!order) return state;
  const next = ((): Order => {
    switch (event.type) {
      case 'PaymentRequested':
        return { ...order, attempt: event.attempt };
      case 'PaymentSucceeded':
        return { ...order, status: 'PAID', chargeObserved: true };
      case 'PaymentFailed':
        return { ...order, status: 'PAYMENT_FAILED' };
      case 'PaymentUnknown':
      case 'ConfirmRequested':
        return order;
      case 'OrderConfirmed':
        return { ...order, status: 'CONFIRMED' };
      case 'RefundRequested':
        return { ...order, status: 'REFUNDING', refundReason: event.reason };
      case 'OrderRefunded':
        return { ...order, status: 'REFUNDED' };
      case 'RefundStuck':
        return { ...order, status: 'REFUND_STUCK' };
      case 'OrderFailed':
        // A decline keeps the more specific PAYMENT_FAILED; otherwise FAILED.
        return order.status === 'PAYMENT_FAILED' ? order : { ...order, status: 'FAILED' };
    }
  })();
  return { ...state, [event.orderId]: next };
}

function owed(orderId: string, order: Order): Effect[] {
  const ref = { orderId, performanceId: order.performanceId };
  switch (order.status) {
    case 'PENDING_PAYMENT':
      return order.attempt === 0
        ? []
        : [
            {
              type: 'Charge',
              ...ref,
              paymentToken: order.paymentToken,
              amountCents: order.amountCents,
              attempt: order.attempt,
            },
            { type: 'Timeout', ...ref, attempt: order.attempt },
          ];
    case 'PAID':
      return [{ type: 'Confirm', ...ref, holdId: order.holdId }];
    case 'REFUNDING':
      return order.refundReason ? [{ type: 'Refund', ...ref, reason: order.refundReason }] : [];
    default:
      return [];
  }
}

/** Effects every order is still waiting on — re-emitted by the host after restore. */
export function pendingEffects(state: SagaState): Effect[] {
  return Object.entries(state).flatMap(([orderId, order]) => owed(orderId, order));
}

/** Effects for freshly appended events; `state` is the state AFTER applying them. */
export function effectsFor(events: readonly SagaEvent[], state: SagaState): Effect[] {
  return events.flatMap((event): Effect[] => {
    const order = state[event.orderId];
    if (!order) return [];
    const ref = { orderId: event.orderId, performanceId: event.performanceId };
    switch (event.type) {
      case 'PaymentRequested':
        return [
          {
            type: 'Charge',
            ...ref,
            paymentToken: order.paymentToken,
            amountCents: order.amountCents,
            attempt: event.attempt,
          },
          { type: 'Timeout', ...ref, attempt: event.attempt },
        ];
      case 'ConfirmRequested':
        return [{ type: 'Confirm', ...ref, holdId: event.holdId }];
      case 'RefundRequested':
        return [{ type: 'Refund', ...ref, reason: event.reason }];
      default:
        return [];
    }
  });
}
