import { describe, expect, it } from 'vitest';
import { RETRY_DELAYS_MS } from '@seatlock/messaging';
import { MockPsp } from './mock-psp.js';

const charge = (orderId: string, paymentToken: string) => ({ orderId, performanceId: 'p1', paymentToken, amountCents: 1000 });
const refund = (orderId: string, reason: 'HOLD_LOST' | 'LATE_PAYMENT' = 'HOLD_LOST') => ({ orderId, performanceId: 'p1', reason });

describe('MockPsp charge', () => {
  it('tok_ok succeeds; redelivery re-reports, one charge', () => {
    const psp = new MockPsp(1000);
    expect(psp.charge(charge('o1', 'tok_ok'), 1)).toEqual({ kind: 'result', outcome: 'SUCCEEDED', repeat: 1 });
    expect(psp.charge(charge('o1', 'tok_ok'), 2)).toEqual({ kind: 'result', outcome: 'SUCCEEDED', repeat: 1 });
    expect(psp.snapshot('o1')).toMatchObject({ charged: true, chargeCount: 1 });
  });
  it('unknown token behaves as tok_ok', () => {
    const psp = new MockPsp(1000);
    expect(psp.charge(charge('o1', 'tok_whatever'), 1)).toMatchObject({ outcome: 'SUCCEEDED' });
  });
  it('tok_decline declines, nothing charged', () => {
    const psp = new MockPsp(1000);
    expect(psp.charge(charge('o1', 'tok_decline'), 1)).toEqual({ kind: 'result', outcome: 'DECLINED', repeat: 1 });
    expect(psp.snapshot('o1')).toMatchObject({ charged: false, chargeCount: 0 });
  });
  it('tok_flaky throws on deliveries 1-2 then succeeds, single charge', () => {
    const psp = new MockPsp(1000);
    expect(() => psp.charge(charge('o1', 'tok_flaky'), 1)).toThrow();
    expect(() => psp.charge(charge('o1', 'tok_flaky'), 2)).toThrow();
    expect(psp.snapshot('o1').chargeCount).toBe(0);
    expect(psp.charge(charge('o1', 'tok_flaky'), 3)).toMatchObject({ outcome: 'SUCCEEDED' });
    expect(psp.snapshot('o1').chargeCount).toBe(1);
  });
  it('tok_timeout is silent and uncharged', () => {
    const psp = new MockPsp(1000);
    expect(psp.charge(charge('o1', 'tok_timeout'), 1)).toEqual({ kind: 'silent' });
    expect(psp.snapshot('o1').charged).toBe(false);
  });
  it('tok_lost is silent but charged', () => {
    const psp = new MockPsp(1000);
    expect(psp.charge(charge('o1', 'tok_lost'), 1)).toEqual({ kind: 'silent' });
    expect(psp.snapshot('o1')).toMatchObject({ charged: true, chargeCount: 1 });
  });
  it('tok_slow charges now, result carries slowDelayMs', () => {
    const psp = new MockPsp(4321);
    expect(psp.charge(charge('o1', 'tok_slow'), 1)).toEqual({ kind: 'result', outcome: 'SUCCEEDED', repeat: 1, delayMs: 4321 });
    expect(psp.snapshot('o1').chargeCount).toBe(1);
  });
  it('tok_dup reports twice, one charge', () => {
    const psp = new MockPsp(1000);
    expect(psp.charge(charge('o1', 'tok_dup'), 1)).toMatchObject({ outcome: 'SUCCEEDED', repeat: 2 });
    expect(psp.snapshot('o1').chargeCount).toBe(1);
  });
});

describe('MockPsp refund', () => {
  it('refunds a charged payment once', () => {
    const psp = new MockPsp(1000);
    psp.charge(charge('o1', 'tok_ok'), 1);
    expect(psp.refund(refund('o1'), 1)).toEqual({ outcome: 'SUCCEEDED' });
    expect(psp.snapshot('o1')).toMatchObject({ refunded: true, refundCount: 1 });
  });
  it('double refund with a different reason: still one refund', () => {
    const psp = new MockPsp(1000);
    psp.charge(charge('o1', 'tok_ok'), 1);
    psp.refund(refund('o1', 'HOLD_LOST'), 1);
    expect(psp.refund(refund('o1', 'LATE_PAYMENT'), 1)).toEqual({ outcome: 'SUCCEEDED' });
    expect(psp.snapshot('o1').refundCount).toBe(1);
  });
  it('never charged -> NOT_CHARGED, not cached: late charge then refund still refunds', () => {
    const psp = new MockPsp(1000);
    expect(psp.refund(refund('o1'), 1)).toEqual({ outcome: 'NOT_CHARGED' });
    expect(psp.snapshot('o1').refundCount).toBe(0);
    psp.charge(charge('o1', 'tok_ok'), 1);
    expect(psp.refund(refund('o1'), 2)).toEqual({ outcome: 'SUCCEEDED' });
    expect(psp.snapshot('o1').refundCount).toBe(1);
  });
  it('declined / timed-out payments are NOT_CHARGED', () => {
    const psp = new MockPsp(1000);
    psp.charge(charge('o1', 'tok_decline'), 1);
    psp.charge(charge('o2', 'tok_timeout'), 1);
    expect(psp.refund(refund('o1'), 1)).toEqual({ outcome: 'NOT_CHARGED' });
    expect(psp.refund(refund('o2'), 1)).toEqual({ outcome: 'NOT_CHARGED' });
  });
  it('refunds a pending tok_slow and a tok_lost charge', () => {
    const psp = new MockPsp(1000);
    psp.charge(charge('o1', 'tok_slow'), 1);
    psp.charge(charge('o2', 'tok_lost'), 1);
    expect(psp.refund(refund('o1'), 1)).toEqual({ outcome: 'SUCCEEDED' });
    expect(psp.refund(refund('o2'), 1)).toEqual({ outcome: 'SUCCEEDED' });
  });
  it('tok_refund_fail throws on the first 4 deliveries then succeeds', () => {
    const psp = new MockPsp(1000);
    psp.charge(charge('o1', 'tok_refund_fail'), 1);
    for (let d = 1; d <= 1 + RETRY_DELAYS_MS.length; d++) {
      expect(() => psp.refund(refund('o1'), d)).toThrow();
    }
    expect(psp.snapshot('o1').refundCount).toBe(0);
    expect(psp.refund(refund('o1'), 5)).toEqual({ outcome: 'SUCCEEDED' });
    expect(psp.snapshot('o1').refundCount).toBe(1);
  });
  it('requests count every delivery; counts only executions (idempotent)', () => {
    const psp = new MockPsp(1000);
    expect(() => psp.charge(charge('o1', 'tok_flaky'), 1)).toThrow();
    expect(() => psp.charge(charge('o1', 'tok_flaky'), 2)).toThrow();
    psp.charge(charge('o1', 'tok_flaky'), 3);
    psp.charge(charge('o1', 'tok_flaky'), 4);
    psp.refund(refund('o1', 'HOLD_LOST'), 1);
    psp.refund(refund('o1', 'LATE_PAYMENT'), 1);
    expect(psp.snapshot('o1')).toEqual({
      charged: true,
      refunded: true,
      chargeRequests: 4,
      refundRequests: 2,
      chargeCount: 1,
      refundCount: 1,
    });
  });
  it('unknown payment: all zero', () => {
    expect(new MockPsp(1000).snapshot('nope')).toEqual({
      charged: false,
      refunded: false,
      chargeRequests: 0,
      refundRequests: 0,
      chargeCount: 0,
      refundCount: 0,
    });
  });
  it('totals sum charges and refunds', () => {
    const psp = new MockPsp(1000);
    psp.charge(charge('o1', 'tok_ok'), 1);
    psp.charge(charge('o2', 'tok_ok'), 1);
    psp.refund(refund('o1'), 1);
    expect(psp.totals()).toEqual({ charges: 2, refunds: 1 });
  });
});
