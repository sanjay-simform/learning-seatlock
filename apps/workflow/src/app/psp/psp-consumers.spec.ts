import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Envelope } from '@seatlock/contracts';
import { topology, type WorkQueue } from '@seatlock/messaging';
import {
  encodeChargeTask,
  encodeRefundTask,
  type SagaCommand,
} from '@seatlock/checkout-codec';
import { unpackEnvelope } from '@seatlock/messaging';
import { MockPsp } from './mock-psp.js';
import { startPspConsumers } from './psp-consumers.js';

type Handler = (env: Envelope, raw: never) => Promise<void>;
type Opts = { onDeadLetter?: (env: Envelope, lastError: string) => Promise<void> };

const SLOW = 5000;
const meta = { correlationId: 'c', causationId: 'c' };
const env = (packed: { bytes: Uint8Array }): Envelope => unpackEnvelope(packed.bytes);
const charge = (orderId: string, paymentToken: string) =>
  env(encodeChargeTask({ orderId, performanceId: 'p1', paymentToken, amountCents: 100 }, meta));
const refund = (orderId: string, reason: 'HOLD_LOST' | 'LATE_PAYMENT' = 'HOLD_LOST') =>
  env(encodeRefundTask({ orderId, performanceId: 'p1', reason }, meta));

async function setup() {
  const q = topology().queues;
  const handlers = new Map<string, { handler: Handler; opts: Opts }>();
  const queue = {
    consume: async (spec: { name: string }, handler: Handler, opts: Opts = {}) => {
      handlers.set(spec.name, { handler, opts });
    },
  } as unknown as WorkQueue;
  const sent: SagaCommand[] = [];
  const consumers = await startPspConsumers({
    queue,
    psp: new MockPsp(SLOW),
    queues: q,
    sendSagaCommand: async (c) => {
      sent.push(c);
    },
  });
  const chargeH = handlers.get(q.paymentCharge.name)!;
  const refundH = handlers.get(q.paymentRefund.name)!;
  return {
    sent,
    consumers,
    doCharge: (e: Envelope) => chargeH.handler(e, undefined as never),
    doRefund: (e: Envelope) => refundH.handler(e, undefined as never),
    deadLetter: (e: Envelope) => refundH.opts.onDeadLetter!(e, 'boom'),
  };
}

const paymentResult = (orderId: string, outcome: 'SUCCEEDED' | 'DECLINED'): SagaCommand => ({
  type: 'PaymentResult',
  orderId,
  performanceId: 'p1',
  outcome,
});

describe('startPspConsumers', () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it('tok_ok -> one SUCCEEDED PaymentResult with performanceId', async () => {
    const s = await setup();
    await s.doCharge(charge('o1', 'tok_ok'));
    expect(s.sent).toEqual([paymentResult('o1', 'SUCCEEDED')]);
  });

  it('tok_decline -> DECLINED', async () => {
    const s = await setup();
    await s.doCharge(charge('o1', 'tok_decline'));
    expect(s.sent).toEqual([paymentResult('o1', 'DECLINED')]);
  });

  it('tok_dup -> two sends', async () => {
    const s = await setup();
    await s.doCharge(charge('o1', 'tok_dup'));
    expect(s.sent).toEqual([paymentResult('o1', 'SUCCEEDED'), paymentResult('o1', 'SUCCEEDED')]);
  });

  it('tok_timeout / tok_lost -> no result', async () => {
    const s = await setup();
    await s.doCharge(charge('o1', 'tok_timeout'));
    await s.doCharge(charge('o2', 'tok_lost'));
    await vi.advanceTimersByTimeAsync(SLOW * 2);
    expect(s.sent).toEqual([]);
  });

  it('tok_slow -> nothing until slowDelayMs, then one; redelivery pending or after is a no-op', async () => {
    const s = await setup();
    await s.doCharge(charge('o1', 'tok_slow'));
    await vi.advanceTimersByTimeAsync(SLOW - 1);
    expect(s.sent).toEqual([]);
    await s.doCharge(charge('o1', 'tok_slow')); // while pending
    await vi.advanceTimersByTimeAsync(1);
    expect(s.sent).toEqual([paymentResult('o1', 'SUCCEEDED')]);
    await s.doCharge(charge('o1', 'tok_slow')); // after reported
    await vi.advanceTimersByTimeAsync(SLOW * 2);
    expect(s.sent).toHaveLength(1);
  });

  it('stop() clears pending slow timers', async () => {
    const s = await setup();
    await s.doCharge(charge('o1', 'tok_slow'));
    s.consumers.stop();
    await vi.advanceTimersByTimeAsync(SLOW * 2);
    expect(s.sent).toEqual([]);
  });

  it('tok_flaky handler rejects (WorkQueue retries) then succeeds on delivery 3', async () => {
    const s = await setup();
    await expect(s.doCharge(charge('o1', 'tok_flaky'))).rejects.toThrow();
    await expect(s.doCharge(charge('o1', 'tok_flaky'))).rejects.toThrow();
    await s.doCharge(charge('o1', 'tok_flaky'));
    expect(s.sent).toEqual([paymentResult('o1', 'SUCCEEDED')]);
  });

  it('refund echoes reason; NOT_CHARGED when never charged', async () => {
    const s = await setup();
    await s.doRefund(refund('o9', 'LATE_PAYMENT'));
    await s.doCharge(charge('o1', 'tok_ok'));
    await s.doRefund(refund('o1', 'HOLD_LOST'));
    expect(s.sent[0]).toEqual({ type: 'RefundResult', orderId: 'o9', performanceId: 'p1', outcome: 'NOT_CHARGED', reason: 'LATE_PAYMENT' });
    expect(s.sent[2]).toEqual({ type: 'RefundResult', orderId: 'o1', performanceId: 'p1', outcome: 'SUCCEEDED', reason: 'HOLD_LOST' });
  });

  it('tok_refund_fail rejects; refund dead-letter hook sends RefundGaveUp', async () => {
    const s = await setup();
    await s.doCharge(charge('o1', 'tok_refund_fail'));
    await expect(s.doRefund(refund('o1'))).rejects.toThrow();
    await s.deadLetter(refund('o1', 'LATE_PAYMENT'));
    expect(s.sent.at(-1)).toEqual({ type: 'RefundGaveUp', orderId: 'o1', performanceId: 'p1', reason: 'LATE_PAYMENT' });
  });
});
