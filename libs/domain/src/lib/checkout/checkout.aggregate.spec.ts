import { describe, expect, it } from 'vitest';
import { specFor } from '../../testing/machine-spec.js';
import { effectsFor, pendingEffects } from './checkout.aggregate.js';
import { checkoutMachine } from './checkout.machine.js';
import type { SagaEvent, SagaInput, SagaState } from './types.js';

const spec = specFor(checkoutMachine);
const ref = { orderId: 'o1', performanceId: 'p1' } as const;

const start: SagaInput = {
  type: 'StartCheckout',
  ...ref,
  holdId: 'h1',
  paymentToken: 'tok_ok',
  amountCents: 5000,
};
const started: SagaEvent = {
  type: 'CheckoutStarted',
  ...ref,
  holdId: 'h1',
  paymentToken: 'tok_ok',
  amountCents: 5000,
};
const requested = (attempt: number): SagaEvent => ({ type: 'PaymentRequested', ...ref, attempt });
const succeeded: SagaEvent = { type: 'PaymentSucceeded', ...ref };
const confirmRequested: SagaEvent = { type: 'ConfirmRequested', ...ref, holdId: 'h1' };
const confirmed: SagaEvent = { type: 'OrderConfirmed', ...ref, seatIds: ['A-1'] };
const refundRequested = (
  reason: 'PAYMENT_UNKNOWN' | 'HOLD_LOST' | 'PERFORMANCE_CANCELLED' | 'LATE_PAYMENT',
): SagaEvent => ({ type: 'RefundRequested', ...ref, reason });
const refunded: SagaEvent = { type: 'OrderRefunded', ...ref };
const unknown: SagaEvent = { type: 'PaymentUnknown', ...ref };
const paymentFailed: SagaEvent = { type: 'PaymentFailed', ...ref, reason: 'DECLINED' };
const failed = (reason: 'DECLINED' | 'NOT_CHARGED'): SagaEvent => ({ type: 'OrderFailed', ...ref, reason });

const paySucceeded: SagaInput = { type: 'PaymentResult', orderId: 'o1', outcome: 'SUCCEEDED' };
const payDeclined: SagaInput = { type: 'PaymentResult', orderId: 'o1', outcome: 'DECLINED' };
type Reason = 'PAYMENT_UNKNOWN' | 'HOLD_LOST' | 'PERFORMANCE_CANCELLED' | 'LATE_PAYMENT';
const refundOkFor = (reason: Reason): SagaInput => ({ type: 'RefundResult', orderId: 'o1', outcome: 'SUCCEEDED', reason });
const notChargedFor = (reason: Reason): SagaInput => ({
  type: 'RefundResult',
  orderId: 'o1',
  outcome: 'NOT_CHARGED',
  reason,
});
const refundOk = refundOkFor('PAYMENT_UNKNOWN');
const refundNotCharged = notChargedFor('PAYMENT_UNKNOWN');
const gaveUp = (reason: Reason): SagaInput => ({ type: 'RefundGaveUp', orderId: 'o1', reason });
const timeout = (attempt: number): SagaInput => ({ type: 'PaymentTimeoutElapsed', orderId: 'o1', attempt });
const reservationConfirmed: SagaInput = {
  type: 'ReservationConfirmed',
  performanceId: 'p1',
  seatIds: ['A-1'],
  holdId: 'h1',
};
const holdConfirmRejected: SagaInput = { type: 'HoldConfirmRejected', performanceId: 'p1', holdId: 'h1' };
const cancelled: SagaInput = { type: 'PerformanceCancelled', performanceId: 'p1', seatIds: ['A-1'] };

const pending = [started, requested(1)];
const paid = [...pending, succeeded, confirmRequested];
const confirmedRun = [...paid, confirmed];
const declinedRun = [...pending, paymentFailed, failed('DECLINED')];
const unknownRun = [...pending, requested(2), requested(3), unknown, refundRequested('PAYMENT_UNKNOWN')];
const notChargedRun = [...unknownRun, failed('NOT_CHARGED')];

const fold = (events: readonly SagaEvent[]): SagaState =>
  events.reduce(checkoutMachine.apply, checkoutMachine.initial);
const statusAfter = (events: readonly SagaEvent[]) => fold(events)['o1']?.status;

/** Drive the machine from inputs (decide -> apply), returning the final state and event log. */
function run(inputs: readonly SagaInput[], from: readonly SagaEvent[] = []) {
  let state = fold(from);
  const log: SagaEvent[] = [...from];
  for (const input of inputs) {
    const events = checkoutMachine.decide(state, input);
    log.push(...events);
    state = events.reduce(checkoutMachine.apply, state);
  }
  return { state, log };
}

describe('checkout saga — happy path', () => {
  it('StartCheckout starts the order and requests payment attempt 1', () => {
    expect(spec.given([]).when(start)).toEqual([started, requested(1)]);
  });

  it('payment success requests confirmation', () => {
    expect(spec.given(pending).when(paySucceeded)).toEqual([succeeded, confirmRequested]);
  });

  it('ReservationConfirmed for the paid hold confirms the order', () => {
    expect(spec.given(paid).when(reservationConfirmed)).toEqual([confirmed]);
  });

  it('OrderConfirmed carries the input seatIds in order', () => {
    expect(spec.given(paid).when({ ...reservationConfirmed, seatIds: ['A-1', 'A-2'] })).toEqual([
      { ...confirmed, seatIds: ['A-1', 'A-2'] },
    ]);
  });

  it('ReservationConfirmed for another hold or performance is ignored', () => {
    expect(spec.given(paid).when({ ...reservationConfirmed, holdId: 'h2' })).toEqual([]);
    expect(spec.given(paid).when({ ...reservationConfirmed, performanceId: 'p2' })).toEqual([]);
  });
});

describe('checkout saga — decline', () => {
  it('DECLINED fails the payment and the order', () => {
    expect(spec.given(pending).when(payDeclined)).toEqual([paymentFailed, failed('DECLINED')]);
    expect(statusAfter(declinedRun)).toBe('PAYMENT_FAILED');
  });
});

describe('checkout saga — payment timeout', () => {
  it('timeout on attempt 1 and 2 requests the next attempt', () => {
    expect(spec.given(pending).when(timeout(1))).toEqual([requested(2)]);
    expect(spec.given([...pending, requested(2)]).when(timeout(2))).toEqual([requested(3)]);
  });

  it('timeout on attempt 3 concludes unknown and requests a refund-if-charged', () => {
    expect(spec.given([...pending, requested(2), requested(3)]).when(timeout(3))).toEqual([
      unknown,
      refundRequested('PAYMENT_UNKNOWN'),
    ]);
    expect(statusAfter(unknownRun)).toBe('REFUNDING');
  });

  it('a stale timeout (not the current attempt) is a no-op', () => {
    expect(spec.given([...pending, requested(2)]).when(timeout(1))).toEqual([]);
    expect(spec.given(pending).when(timeout(2))).toEqual([]);
  });

  it('a timeout after payment settled is a no-op', () => {
    expect(spec.given(paid).when(timeout(1))).toEqual([]);
  });

  it('refund NOT_CHARGED after unknown payment fails the order', () => {
    expect(spec.given(unknownRun).when(refundNotCharged)).toEqual([failed('NOT_CHARGED')]);
    expect(statusAfter(notChargedRun)).toBe('FAILED');
  });

  it('refund SUCCEEDED after unknown payment refunds the order', () => {
    expect(spec.given(unknownRun).when(refundOk)).toEqual([refunded]);
    expect(statusAfter([...unknownRun, refunded])).toBe('REFUNDED');
  });
});

describe('checkout saga — hold lost', () => {
  it('HoldConfirmRejected after payment requests a HOLD_LOST refund', () => {
    expect(spec.given(paid).when(holdConfirmRejected)).toEqual([refundRequested('HOLD_LOST')]);
  });

  it('the HOLD_LOST refund completes as OrderRefunded', () => {
    const given = [...paid, refundRequested('HOLD_LOST')];
    expect(spec.given(given).when(refundOkFor('HOLD_LOST'))).toEqual([refunded]);
    expect(statusAfter([...given, refunded])).toBe('REFUNDED');
  });

  it('HoldExpired is informational (no-op) in every state', () => {
    const expired: SagaInput = { type: 'HoldExpired', performanceId: 'p1', seatIds: ['A-1'], holdId: 'h1' };
    for (const given of [pending, paid, confirmedRun, unknownRun]) {
      expect(spec.given(given).when(expired)).toEqual([]);
    }
  });

  it('NOT_CHARGED for an order with an observed charge never concludes it: stays REFUNDING', () => {
    const given = [...paid, refundRequested('HOLD_LOST')];
    expect(spec.given(given).when(notChargedFor('HOLD_LOST'))).toEqual([]);
    expect(statusAfter(given)).toBe('REFUNDING');
    expect(pendingEffects(fold(given))).toEqual([{ type: 'Refund', ...ref, reason: 'HOLD_LOST' }]);
  });

  it('a stale RefundResult answering a different refund reason is a no-op', () => {
    const given = [...paid, refundRequested('HOLD_LOST')];
    expect(spec.given(given).when(refundOkFor('PERFORMANCE_CANCELLED'))).toEqual([]);
    expect(spec.given(given).when(notChargedFor('PAYMENT_UNKNOWN'))).toEqual([]);
  });
});

describe('checkout saga — performance cancelled', () => {
  const o2 = { orderId: 'o2', performanceId: 'p1' } as const;
  const o3 = { orderId: 'o3', performanceId: 'p1' } as const;
  const other = { orderId: 'o4', performanceId: 'p2' } as const;

  it('refunds every PAID and CONFIRMED order of that performance, nothing else', () => {
    const given: SagaEvent[] = [
      ...confirmedRun,
      { ...started, ...o2, holdId: 'h2' },
      { type: 'PaymentRequested', ...o2, attempt: 1 },
      { type: 'PaymentSucceeded', ...o2 },
      { type: 'ConfirmRequested', ...o2, holdId: 'h2' },
      { ...started, ...o3, holdId: 'h3' },
      { type: 'PaymentRequested', ...o3, attempt: 1 },
      { ...started, ...other, holdId: 'h4' },
      { type: 'PaymentRequested', ...other, attempt: 1 },
      { type: 'PaymentSucceeded', ...other },
      { type: 'ConfirmRequested', ...other, holdId: 'h4' },
    ];
    expect(spec.given(given).when(cancelled)).toEqual([
      refundRequested('PERFORMANCE_CANCELLED'),
      { type: 'RefundRequested', ...o2, reason: 'PERFORMANCE_CANCELLED' },
    ]);
  });

  it('cancel while pending: late payment is refunded via HOLD_LOST', () => {
    // seat-writer answers the ConfirmReservation with HoldConfirmRejected (seats CANCELLED)
    const { state, log } = run([start, cancelled, paySucceeded, holdConfirmRejected]);
    expect(log).toEqual([...pending, succeeded, confirmRequested, refundRequested('HOLD_LOST')]);
    expect(state['o1']).toMatchObject({ status: 'REFUNDING', refundReason: 'HOLD_LOST', chargeObserved: true });
  });

  it('cancel with an order already refunding is a no-op for it', () => {
    expect(spec.given([...paid, refundRequested('HOLD_LOST')]).when(cancelled)).toEqual([]);
  });
});

describe('checkout saga — duplicates and late inputs', () => {
  it('duplicate PaymentResult is a no-op', () => {
    expect(spec.given(paid).when(paySucceeded)).toEqual([]);
    expect(spec.given(confirmedRun).when(paySucceeded)).toEqual([]);
    expect(spec.given(paid).when(payDeclined)).toEqual([]);
  });

  it('second StartCheckout for the same orderId is a no-op', () => {
    expect(spec.given(pending).when(start)).toEqual([]);
    expect(spec.given(declinedRun).when(start)).toEqual([]);
  });

  it('StartCheckout for a hold with a live order is a no-op', () => {
    expect(spec.given(pending).when({ ...start, orderId: 'o2' })).toEqual([]);
    expect(spec.given(confirmedRun).when({ ...start, orderId: 'o2' })).toEqual([]);
  });

  it('a new order for a hold whose previous order failed is allowed', () => {
    expect(spec.given(declinedRun).when({ ...start, orderId: 'o2' })).toEqual([
      { ...started, orderId: 'o2' },
      { type: 'PaymentRequested', orderId: 'o2', performanceId: 'p1', attempt: 1 },
    ]);
  });

  it('results in a terminal state are no-ops', () => {
    const refundedRun = [...unknownRun, refunded];
    const stuckRun: SagaEvent[] = [...unknownRun, { type: 'RefundStuck', ...ref }];
    for (const given of [refundedRun, stuckRun, notChargedRun, declinedRun]) {
      // A matching successful refund resolves a STUCK refund (see 'refund stuck'); a no-op everywhere else.
      // ...and a matching NOT_CHARGED concludes a stuck unknown-outcome refund (see 'refund stuck').
      if (given !== stuckRun) expect(spec.given(given).when(refundOk)).toEqual([]);
      if (given !== stuckRun) expect(spec.given(given).when(refundNotCharged)).toEqual([]);
      expect(spec.given(given).when(payDeclined)).toEqual([]);
      expect(spec.given(given).when(timeout(3))).toEqual([]);
      expect(spec.given(given).when(gaveUp('PAYMENT_UNKNOWN'))).toEqual([]);
      expect(spec.given(given).when(reservationConfirmed)).toEqual([]);
      expect(spec.given(given).when(holdConfirmRejected)).toEqual([]);
    }
  });

  it('inputs for an unknown order are no-ops', () => {
    expect(spec.given([]).when(paySucceeded)).toEqual([]);
    expect(spec.given([]).when(refundOk)).toEqual([]);
    expect(spec.given([]).when(timeout(1))).toEqual([]);
    expect(spec.given([]).when(gaveUp('PAYMENT_UNKNOWN'))).toEqual([]);
  });

  it('duplicate refund result after refund is a no-op; duplicate confirm fact is a no-op', () => {
    expect(spec.given([...unknownRun, refunded]).when(refundOk)).toEqual([]);
    expect(spec.given(confirmedRun).when(reservationConfirmed)).toEqual([]);
  });
});

describe('checkout saga — refund stuck', () => {
  it('RefundGaveUp while REFUNDING marks the refund stuck', () => {
    expect(spec.given(unknownRun).when(gaveUp('PAYMENT_UNKNOWN'))).toEqual([
      { type: 'RefundStuck', ...ref },
    ]);
    expect(statusAfter([...unknownRun, { type: 'RefundStuck', ...ref }])).toBe('REFUND_STUCK');
  });

  it('RefundGaveUp for a stale refund reason is a no-op; matching reason -> RefundStuck', () => {
    const lateRefunding = [...notChargedRun, succeeded, refundRequested('LATE_PAYMENT')];
    expect(spec.given(lateRefunding).when(gaveUp('PAYMENT_UNKNOWN'))).toEqual([]);
    expect(spec.given(lateRefunding).when(gaveUp('LATE_PAYMENT'))).toEqual([{ type: 'RefundStuck', ...ref }]);
  });

  it('RefundGaveUp outside REFUNDING is a no-op', () => {
    expect(spec.given(paid).when(gaveUp('PAYMENT_UNKNOWN'))).toEqual([]);
  });

  const stuckRun: SagaEvent[] = [...unknownRun, { type: 'RefundStuck', ...ref }];

  it('a successful refund of the stuck reason (DLQ requeue) resolves it -> REFUNDED', () => {
    expect(spec.given(stuckRun).when(refundOk)).toEqual([refunded]);
    expect(statusAfter([...stuckRun, refunded])).toBe('REFUNDED');
  });

  it('stuck: wrong-reason success or NOT_CHARGED is a no-op; duplicate after REFUNDED is a no-op', () => {
    expect(spec.given(stuckRun).when(refundOkFor('HOLD_LOST'))).toEqual([]);
    expect(spec.given(stuckRun).when(notChargedFor('HOLD_LOST'))).toEqual([]);
    expect(spec.given([...stuckRun, refunded]).when(refundOk)).toEqual([]);
  });

  it('stuck unknown-outcome refund + matching NOT_CHARGED (requeued refund) -> OrderFailed', () => {
    expect(spec.given(stuckRun).when(refundNotCharged)).toEqual([failed('NOT_CHARGED')]);
    expect(statusAfter([...stuckRun, failed('NOT_CHARGED')])).toBe('FAILED');
  });

  it('stuck -> NOT_CHARGED -> late SUCCEEDED refunds as LATE_PAYMENT (no leaked charge)', () => {
    const { state, log } = run([refundNotCharged, paySucceeded], stuckRun);
    expect(log).toEqual([...stuckRun, failed('NOT_CHARGED'), succeeded, refundRequested('LATE_PAYMENT')]);
    expect(state['o1']?.status).toBe('REFUNDING');
    expect(pendingEffects(state)).toEqual([{ type: 'Refund', ...ref, reason: 'LATE_PAYMENT' }]);
  });

  it('stuck + late SUCCEEDED first resumes the PAYMENT_UNKNOWN refund; a later NOT_CHARGED is ignored', () => {
    const resumed = [succeeded, refundRequested('PAYMENT_UNKNOWN')];
    expect(spec.given(stuckRun).when(paySucceeded)).toEqual(resumed);
    const { state, log } = run([paySucceeded, refundNotCharged], stuckRun);
    expect(log).toEqual([...stuckRun, ...resumed]);
    expect(state['o1']).toMatchObject({ status: 'REFUNDING', refundReason: 'PAYMENT_UNKNOWN', chargeObserved: true });
    expect(pendingEffects(state)).toEqual([{ type: 'Refund', ...ref, reason: 'PAYMENT_UNKNOWN' }]);
    expect(spec.given([...stuckRun, ...resumed]).when(paySucceeded)).toEqual([]); // (c) duplicate
    expect(spec.given([...stuckRun, ...resumed]).when(refundOk)).toEqual([refunded]);
  });

  it('stuck: both arrival orders of NOT_CHARGED / late SUCCEEDED end REFUNDED (charge refunded)', () => {
    const orders: SagaInput[][] = [
      [refundNotCharged, paySucceeded, refundOkFor('LATE_PAYMENT')],
      [paySucceeded, refundNotCharged, refundOk],
    ];
    for (const inputs of orders) {
      const { state } = run(inputs, stuckRun);
      expect(state['o1']).toMatchObject({ status: 'REFUNDED', chargeObserved: true });
      expect(pendingEffects(state)).toEqual([]);
    }
  });

  it('stuck with an observed charge: duplicate SUCCEEDED is a no-op', () => {
    const lateStuck: SagaEvent[] = [...notChargedRun, succeeded, refundRequested('LATE_PAYMENT'), { type: 'RefundStuck', ...ref }];
    expect(spec.given(lateStuck).when(paySucceeded)).toEqual([]);
  });

  it('stuck with an observed charge: NOT_CHARGED never concludes it', () => {
    const lateStuck: SagaEvent[] = [
      ...notChargedRun,
      succeeded,
      refundRequested('LATE_PAYMENT'),
      { type: 'RefundStuck', ...ref },
    ];
    expect(spec.given(lateStuck).when(notChargedFor('LATE_PAYMENT'))).toEqual([]);
    expect(statusAfter(lateStuck)).toBe('REFUND_STUCK');
  });

  it('stuck: PerformanceCancelled / HoldConfirmRejected are no-ops', () => {
    expect(spec.given(stuckRun).when(cancelled)).toEqual([]);
    expect(spec.given(stuckRun).when(holdConfirmRejected)).toEqual([]);
  });

  it('REFUND_STUCK keeps its refund reason and owes nothing on restore', () => {
    expect(fold(stuckRun)['o1']?.refundReason).toBe('PAYMENT_UNKNOWN');
    expect(pendingEffects(fold(stuckRun))).toEqual([]);
  });
});

describe('checkout saga — late success never leaks a charge', () => {
  const lateRefund = [succeeded, refundRequested('LATE_PAYMENT')];

  it('SUCCEEDED after FAILED (unknown -> NOT_CHARGED) refunds as LATE_PAYMENT', () => {
    expect(spec.given(notChargedRun).when(paySucceeded)).toEqual(lateRefund);
    expect(statusAfter([...notChargedRun, ...lateRefund])).toBe('REFUNDING');
  });

  it('SUCCEEDED while REFUNDING for PAYMENT_UNKNOWN refunds as LATE_PAYMENT', () => {
    expect(spec.given(unknownRun).when(paySucceeded)).toEqual(lateRefund);
  });

  it('SUCCEEDED after a DECLINE (PAYMENT_FAILED) refunds as LATE_PAYMENT', () => {
    expect(spec.given(declinedRun).when(paySucceeded)).toEqual(lateRefund);
  });

  it('the LATE_PAYMENT refund completes as OrderRefunded', () => {
    const given = [...notChargedRun, ...lateRefund];
    expect(spec.given(given).when(refundOkFor('LATE_PAYMENT'))).toEqual([refunded]);
    expect(statusAfter([...given, refunded])).toBe('REFUNDED');
  });

  it('(i) the original PAYMENT_UNKNOWN refund answering NOT_CHARGED after a late success is ignored', () => {
    const { state, log } = run([paySucceeded, refundNotCharged], unknownRun);
    expect(log).toEqual([...unknownRun, ...lateRefund]);
    expect(state['o1']).toMatchObject({ status: 'REFUNDING', refundReason: 'LATE_PAYMENT', chargeObserved: true });
    expect(pendingEffects(state)).toEqual([{ type: 'Refund', ...ref, reason: 'LATE_PAYMENT' }]);
  });

  it('(ii) a redelivered NOT_CHARGED after the late success does not flip the order back to FAILED', () => {
    const { state, log } = run([paySucceeded, refundNotCharged], notChargedRun);
    expect(log).toEqual([...notChargedRun, ...lateRefund]);
    expect(state['o1']?.status).toBe('REFUNDING');
  });

  it('NOT_CHARGED for the LATE_PAYMENT refund itself stays REFUNDING (charge was observed)', () => {
    expect(spec.given([...notChargedRun, ...lateRefund]).when(notChargedFor('LATE_PAYMENT'))).toEqual([]);
  });

  it('a second SUCCEEDED after the late refund was requested is a no-op', () => {
    expect(spec.given([...notChargedRun, ...lateRefund]).when(paySucceeded)).toEqual([]);
  });

  it('DECLINED in a concluded-not-charged state is a no-op', () => {
    expect(spec.given(notChargedRun).when(payDeclined)).toEqual([]);
    expect(spec.given(unknownRun).when(payDeclined)).toEqual([]);
  });

  it('SUCCEEDED duplicate while PAID/CONFIRMED/REFUNDING-after-success/REFUNDED is a no-op', () => {
    const refundingAfterPaid = [...paid, refundRequested('HOLD_LOST')];
    for (const given of [paid, confirmedRun, refundingAfterPaid, [...refundingAfterPaid, refunded]]) {
      expect(spec.given(given).when(paySucceeded)).toEqual([]);
    }
  });

  it('SUCCEEDED after the unknown refund succeeded (REFUNDED) is the same charge: no-op', () => {
    expect(spec.given([...unknownRun, refunded]).when(paySucceeded)).toEqual([]);
  });
});

describe('checkout saga — apply and replay', () => {
  it('apply is total: events for unknown orders leave state unchanged', () => {
    const orphans: SagaEvent[] = [
      requested(2),
      succeeded,
      paymentFailed,
      unknown,
      confirmRequested,
      confirmed,
      refundRequested('HOLD_LOST'),
      refunded,
      { type: 'RefundStuck', ...ref },
      failed('DECLINED'),
    ];
    expect(fold(orphans)).toEqual({});
  });

  it('replaying the emitted events of a happy run yields CONFIRMED', () => {
    const { state, log } = run([start, paySucceeded, reservationConfirmed]);
    expect(state['o1']?.status).toBe('CONFIRMED');
    expect(fold(log)).toEqual(state);
  });

  it('replaying the emitted events of a refund run yields REFUNDED', () => {
    const { state, log } = run([start, timeout(1), timeout(2), timeout(3), refundOk]);
    expect(state['o1']?.status).toBe('REFUNDED');
    expect(fold(log)).toEqual(state);
  });
});

describe('checkout saga — effects', () => {
  const charge = (attempt: number) => ({
    type: 'Charge',
    ...ref,
    paymentToken: 'tok_ok',
    amountCents: 5000,
    attempt,
  });
  const timer = (attempt: number) => ({ type: 'Timeout', ...ref, attempt });

  it('pendingEffects after restoring mid-flow lists exactly the owed effect', () => {
    expect(pendingEffects(fold(pending))).toEqual([charge(1), timer(1)]);
    expect(pendingEffects(fold([...pending, requested(2)]))).toEqual([charge(2), timer(2)]);
    expect(pendingEffects(fold(paid))).toEqual([{ type: 'Confirm', ...ref, holdId: 'h1' }]);
    expect(pendingEffects(fold(unknownRun))).toEqual([{ type: 'Refund', ...ref, reason: 'PAYMENT_UNKNOWN' }]);
    for (const done of [confirmedRun, declinedRun, notChargedRun, [...unknownRun, refunded]]) {
      expect(pendingEffects(fold(done))).toEqual([]);
    }
  });

  it('effectsFor matches pendingEffects for the same transition', () => {
    const transitions: [readonly SagaEvent[], SagaInput][] = [
      [[], start],
      [pending, timeout(1)],
      [pending, paySucceeded],
      [[...pending, requested(2), requested(3)], timeout(3)],
      [paid, holdConfirmRejected],
      [confirmedRun, cancelled],
      [notChargedRun, paySucceeded],
      // two orders: o1 CONFIRMED, o2 PAID, o3 still PENDING_PAYMENT (owes a charge, untouched)
      [
        [
          ...confirmedRun,
          { ...started, orderId: 'o2', holdId: 'h2' },
          { type: 'PaymentRequested', orderId: 'o2', performanceId: 'p1', attempt: 1 },
          { type: 'PaymentSucceeded', orderId: 'o2', performanceId: 'p1' },
          { type: 'ConfirmRequested', orderId: 'o2', performanceId: 'p1', holdId: 'h2' },
          { ...started, orderId: 'o3', holdId: 'h3' },
          { type: 'PaymentRequested', orderId: 'o3', performanceId: 'p1', attempt: 1 },
        ],
        cancelled,
      ],
    ];
    for (const [given, input] of transitions) {
      const before = fold(given);
      const events = checkoutMachine.decide(before, input);
      const after = events.reduce(checkoutMachine.apply, before);
      expect(events.length).toBeGreaterThan(0);
      const live = effectsFor(events, after);
      for (const orderId of new Set(events.map((e) => e.orderId))) {
        const mine = (effects: readonly { orderId: string }[]) => effects.filter((e) => e.orderId === orderId);
        expect(mine(live)).toEqual(mine(pendingEffects(after)));
      }
      expect(new Set(live.map((e) => e.orderId))).toEqual(new Set(events.map((e) => e.orderId)));
    }
  });

  it('effectsFor emits nothing for concluding events', () => {
    const after = fold(confirmedRun);
    expect(effectsFor([confirmed], after)).toEqual([]);
  });
});
