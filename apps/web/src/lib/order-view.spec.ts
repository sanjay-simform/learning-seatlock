import { describe, expect, it } from 'vitest';
import type { OrderStatus } from '@/lib/api';
import { describeOrder } from '@/lib/order-view';

const ALL: OrderStatus[] = ['PENDING_PAYMENT', 'PAID', 'CONFIRMED', 'PAYMENT_FAILED', 'REFUNDING', 'REFUNDED', 'REFUND_STUCK', 'FAILED'];

describe('describeOrder', () => {
  it('covers every saga status with 3 steps', () => {
    for (const s of ALL) expect(describeOrder(s).steps).toHaveLength(3);
  });
  it('only terminal statuses are final (polling stops); REFUNDING and in-flight are not', () => {
    expect(ALL.filter((s) => describeOrder(s).final).sort()).toEqual(['CONFIRMED', 'FAILED', 'PAYMENT_FAILED', 'REFUNDED', 'REFUND_STUCK']);
  });
  it('CONFIRMED is all done; failure paths never claim success', () => {
    expect(describeOrder('CONFIRMED').steps.every((x) => x.state === 'done')).toBe(true);
    for (const s of ['PAYMENT_FAILED', 'FAILED', 'REFUND_STUCK'] as const) expect(describeOrder(s).tone).toBe('failure');
  });
});
