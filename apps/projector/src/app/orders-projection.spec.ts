import { describe, expect, it } from 'vitest';
import { encodeSagaEvent } from '@seatlock/checkout-codec';
import type { SagaEvent } from '@seatlock/domain';
import type { Message, Redis } from '@seatlock/messaging';
import { createOrdersProjectionHandler } from './orders-projection.js';

const ref = { orderId: 'o1', performanceId: 'p1' };
const meta = { correlationId: 'c', causationId: 'c' };

function fakeRedis() {
  const hashes: Record<string, Record<string, string>> = {};
  const redis = {
    hset: async (key: string, fields: Record<string, string>) => {
      hashes[key] = { ...hashes[key], ...fields };
    },
  } as unknown as Redis;
  return { hashes, redis };
}

async function run(events: SagaEvent[], dup = false) {
  const { hashes, redis } = fakeRedis();
  const handle = createOrdersProjectionHandler(redis);
  for (const e of events) {
    const msg = { value: Buffer.from(encodeSagaEvent(e, meta).bytes), offset: 0 } as unknown as Message;
    await handle(msg);
    if (dup) await handle(msg);
  }
  return hashes['order:o1'];
}

const started: SagaEvent = { type: 'CheckoutStarted', ...ref, holdId: 'h1', paymentToken: 't', amountCents: 100 };
const paid: SagaEvent[] = [
  { type: 'PaymentRequested', ...ref, attempt: 1 },
  { type: 'PaymentSucceeded', ...ref },
  { type: 'ConfirmRequested', ...ref, holdId: 'h1' },
];
const shape = (h: Record<string, string> | undefined) => ({ ...h, updatedAtMs: typeof h?.['updatedAtMs'] });

describe('orders projection', () => {
  it.each([
    ['started', [started], 'PENDING_PAYMENT'],
    ['paid', [started, ...paid], 'PAID'],
    ['confirmed', [started, ...paid, { type: 'OrderConfirmed', ...ref }], 'CONFIRMED'],
    ['declined', [started, { type: 'PaymentFailed', ...ref, reason: 'DECLINED' }, { type: 'OrderFailed', ...ref, reason: 'DECLINED' }], 'PAYMENT_FAILED'],
    ['unknown outcome', [started, { type: 'PaymentUnknown', ...ref }], 'PENDING_PAYMENT'],
    ['not charged', [started, { type: 'OrderFailed', ...ref, reason: 'NOT_CHARGED' }], 'FAILED'],
    ['refunding', [started, ...paid, { type: 'RefundRequested', ...ref, reason: 'HOLD_LOST' }], 'REFUNDING'],
    ['refunded', [started, ...paid, { type: 'RefundRequested', ...ref, reason: 'HOLD_LOST' }, { type: 'OrderRefunded', ...ref }], 'REFUNDED'],
    ['stuck', [started, ...paid, { type: 'RefundRequested', ...ref, reason: 'HOLD_LOST' }, { type: 'RefundStuck', ...ref }], 'REFUND_STUCK'],
    [
      'late payment',
      [started, { type: 'OrderFailed', ...ref, reason: 'NOT_CHARGED' }, { type: 'PaymentSucceeded', ...ref }, { type: 'RefundRequested', ...ref, reason: 'LATE_PAYMENT' }],
      'REFUNDING',
    ],
  ] as [string, SagaEvent[], string][])('%s -> %s', async (_n, events, status) => {
    const hash = await run(events);
    expect(shape(hash)).toEqual({ status, performanceId: 'p1', holdId: 'h1', updatedAtMs: 'string' });
    expect(Number(hash?.['updatedAtMs'])).toBeGreaterThan(0);
    // duplicates harmless
    expect(shape(await run(events, true))).toEqual(shape(hash));
  });

  it('PaymentRequested alone writes nothing', async () => {
    expect(await run([{ type: 'PaymentRequested', ...ref, attempt: 1 }])).toBeUndefined();
  });
});
