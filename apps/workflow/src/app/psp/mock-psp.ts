// In-memory PSP emulation, behaviour chosen by paymentToken. No I/O: it tells the consumer
// what to do; the consumer owns timers and the saga-commands producer. State is per paymentId
// and process-local (lost on restart) -- it's a mock.
import { RETRY_DELAYS_MS } from '@seatlock/messaging';
import { paymentIdFor, refundIdFor, type ChargeTask, type RefundTask } from '@seatlock/checkout-codec';

export type ChargeOutcome =
  | { readonly kind: 'result'; readonly outcome: 'SUCCEEDED' | 'DECLINED'; readonly repeat: 1 | 2; readonly delayMs?: number }
  | { readonly kind: 'silent' };

export type RefundOutcome = { readonly outcome: 'SUCCEEDED' | 'NOT_CHARGED' };

export interface PspSnapshot {
  readonly charged: boolean;
  readonly refunded: boolean;
  readonly chargeCount: number;
  readonly refundCount: number;
}

interface PaymentState {
  token: string;
  charged: boolean;
  refunded: boolean;
  chargeCount: number;
  refundCount: number;
}

const FLAKY_FAILURES = 2;
const REFUND_FAIL_DELIVERIES = 1 + RETRY_DELAYS_MS.length; // exhausts retries -> dead letter

export class MockPsp {
  private readonly payments = new Map<string, PaymentState>();

  constructor(private readonly slowDelayMs: number) {}

  /** Throws to simulate a transient 5xx (WorkQueue retries). `deliveryNo` is 1-based per paymentId. */
  charge(task: ChargeTask, deliveryNo: number): ChargeOutcome {
    const paymentId = paymentIdFor(task.orderId);
    const token = task.paymentToken;
    if (token === 'tok_flaky' && deliveryNo <= FLAKY_FAILURES) throw new Error(`PSP 503 (tok_flaky, delivery ${deliveryNo})`);
    let p = this.payments.get(paymentId);
    if (!p) {
      p = { token, charged: false, refunded: false, chargeCount: 0, refundCount: 0 };
      this.payments.set(paymentId, p);
    }
    if (token === 'tok_decline') return { kind: 'result', outcome: 'DECLINED', repeat: 1 };
    if (token === 'tok_timeout') return { kind: 'silent' };
    if (!p.charged) {
      p.charged = true;
      p.chargeCount = 1;
    }
    if (token === 'tok_lost') return { kind: 'silent' }; // money moved, answer never arrives
    if (token === 'tok_slow') return { kind: 'result', outcome: 'SUCCEEDED', repeat: 1, delayMs: this.slowDelayMs };
    return { kind: 'result', outcome: 'SUCCEEDED', repeat: token === 'tok_dup' ? 2 : 1 };
  }

  /** Throws for tok_refund_fail's first deliveries. `deliveryNo` is 1-based per refundId. */
  refund(task: RefundTask, deliveryNo: number): RefundOutcome {
    const p = this.payments.get(paymentIdFor(task.orderId));
    // Never charged: NOT cached, so a later charge + refund still refunds.
    if (!p?.charged) return { outcome: 'NOT_CHARGED' };
    if (p.refunded) return { outcome: 'SUCCEEDED' };
    if (p.token === 'tok_refund_fail' && deliveryNo <= REFUND_FAIL_DELIVERIES) {
      throw new Error(`PSP 503 (tok_refund_fail, ${refundIdFor(task.orderId, task.reason)} delivery ${deliveryNo})`);
    }
    p.refunded = true;
    p.refundCount = 1;
    return { outcome: 'SUCCEEDED' };
  }

  snapshot(paymentId: string): PspSnapshot {
    const p = this.payments.get(paymentId);
    return { charged: p?.charged ?? false, refunded: p?.refunded ?? false, chargeCount: p?.chargeCount ?? 0, refundCount: p?.refundCount ?? 0 };
  }

  totals(): { charges: number; refunds: number } {
    let charges = 0;
    let refunds = 0;
    for (const p of this.payments.values()) {
      charges += p.chargeCount;
      refunds += p.refundCount;
    }
    return { charges, refunds };
  }
}
