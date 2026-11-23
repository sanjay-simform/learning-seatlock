import { describe, expect, it } from 'vitest';
import { create } from '@bufbuild/protobuf';
import {
  OrderConfirmedSchema,
  ChargeTaskSchema,
  OrderFailedSchema,
  PaymentFailedSchema,
  PaymentResultSchema,
  RefundGaveUpSchema,
  RefundRequestedSchema,
  RefundResultSchema,
  RefundTaskSchema,
  type Envelope,
} from '@seatlock/contracts';
import type { SagaEvent } from '@seatlock/domain';
import { packEnvelope, unpackEnvelope, unpackPayload, type EnvelopeMeta, type Message } from '@seatlock/messaging';
import { decodeSagaCommand, encodeSagaCommand, type SagaCommand } from './commands.js';
import { decodeSagaEvent, encodeSagaEvent } from './events.js';
import { paymentIdFor, refundIdFor, SagaCodecError } from './ids.js';
import { keyForSagaCommand, keyForSagaEvent } from './keys.js';
import { decodeChargeTask, decodeRefundTask, encodeChargeTask, encodeRefundTask } from './tasks.js';

const meta: EnvelopeMeta = { correlationId: 'corr-1', causationId: 'cause-1' };
const ref = { orderId: 'o-1', performanceId: 'perf-1' };

describe('saga command codec', () => {
  const commands: SagaCommand[] = [
    { type: 'StartCheckout', ...ref, holdId: 'h-1', paymentToken: 'tok', amountCents: 12_345 },
    { type: 'PaymentResult', ...ref, outcome: 'SUCCEEDED' },
    { type: 'PaymentResult', ...ref, outcome: 'DECLINED' },
    { type: 'RefundResult', ...ref, outcome: 'SUCCEEDED', reason: 'LATE_PAYMENT' },
    { type: 'RefundResult', ...ref, outcome: 'NOT_CHARGED', reason: 'HOLD_LOST' },
    { type: 'PaymentTimeoutElapsed', ...ref, attempt: 2 },
    { type: 'RefundGaveUp', ...ref, reason: 'PAYMENT_UNKNOWN' },
  ];
  it.each(commands)('round-trips $type', (command) => {
    const packed = encodeSagaCommand(command, meta);
    expect(packed.headers['type']).toBeDefined();
    expect(decodeSagaCommand(unpackEnvelope(packed.bytes))).toEqual(command);
    expect(keyForSagaCommand(command)).toBe('perf-1');
  });

  it('puts the echoed reason and refundId on the RefundResult wire', () => {
    const env = unpackEnvelope(encodeSagaCommand({ type: 'RefundResult', ...ref, outcome: 'SUCCEEDED', reason: 'LATE_PAYMENT' }, meta).bytes);
    const wire = unpackPayload(env, RefundResultSchema);
    expect(wire.reason).toBe('LATE_PAYMENT');
    expect(wire.refundId).toBe('o-1:refund:LATE_PAYMENT');
  });

  it('returns undefined for an unknown envelope type', () => {
    const env = { ...unpackEnvelope(encodeSagaCommand(commands[0] as SagaCommand, meta).bytes), type: 'x.Unknown' } as Envelope;
    expect(decodeSagaCommand(env)).toBeUndefined();
  });

  const bad = (schema: Parameters<typeof packEnvelope>[0], message: Message | object) =>
    unpackEnvelope(packEnvelope(schema, message as never, meta).bytes);

  it('throws on an empty RefundResult.reason', () => {
    const env = bad(RefundResultSchema, create(RefundResultSchema, { ...ref, outcome: 'SUCCEEDED' }));
    expect(() => decodeSagaCommand(env)).toThrow(SagaCodecError);
  });
  it('throws on an unknown RefundResult.reason', () => {
    const env = bad(RefundResultSchema, create(RefundResultSchema, { ...ref, outcome: 'SUCCEEDED', reason: 'NOPE' }));
    expect(() => decodeSagaCommand(env)).toThrow(/unknown reason/);
  });
  it('throws on an empty/unknown RefundGaveUp.reason', () => {
    expect(() => decodeSagaCommand(bad(RefundGaveUpSchema, create(RefundGaveUpSchema, ref)))).toThrow(SagaCodecError);
    expect(() => decodeSagaCommand(bad(RefundGaveUpSchema, create(RefundGaveUpSchema, { ...ref, reason: 'NOPE' })))).toThrow(
      /unknown reason/,
    );
  });
  it('throws on an unknown RefundResult.outcome', () => {
    const env = bad(RefundResultSchema, create(RefundResultSchema, { ...ref, outcome: 'MAYBE', reason: 'HOLD_LOST' }));
    expect(() => decodeSagaCommand(env)).toThrow(/unknown outcome/);
  });
  it('throws on an empty/unknown PaymentResult.outcome', () => {
    expect(() => decodeSagaCommand(bad(PaymentResultSchema, create(PaymentResultSchema, ref)))).toThrow(SagaCodecError);
    expect(() => decodeSagaCommand(bad(PaymentResultSchema, create(PaymentResultSchema, { ...ref, outcome: 'OK' })))).toThrow(
      SagaCodecError,
    );
  });
});

describe('saga event codec', () => {
  const events: SagaEvent[] = [
    { type: 'CheckoutStarted', ...ref, holdId: 'h-1', paymentToken: 'tok', amountCents: 500 },
    { type: 'PaymentRequested', ...ref, attempt: 1 },
    { type: 'PaymentSucceeded', ...ref },
    { type: 'PaymentFailed', ...ref, reason: 'DECLINED' },
    { type: 'PaymentUnknown', ...ref },
    { type: 'ConfirmRequested', ...ref, holdId: 'h-1' },
    { type: 'OrderConfirmed', ...ref, seatIds: ['A-1', 'A-2'] },
    { type: 'RefundRequested', ...ref, reason: 'PAYMENT_UNKNOWN' },
    { type: 'RefundRequested', ...ref, reason: 'PERFORMANCE_CANCELLED' },
    { type: 'OrderRefunded', ...ref },
    { type: 'RefundStuck', ...ref },
    { type: 'OrderFailed', ...ref, reason: 'DECLINED' },
    { type: 'OrderFailed', ...ref, reason: 'NOT_CHARGED' },
  ];
  it.each(events)('round-trips $type', (event) => {
    expect(decodeSagaEvent(unpackEnvelope(encodeSagaEvent(event, meta).bytes))).toEqual(event);
    expect(keyForSagaEvent(event)).toBe('perf-1');
  });

  const badEvent = (schema: Parameters<typeof packEnvelope>[0], message: object) =>
    unpackEnvelope(packEnvelope(schema, message as never, meta).bytes);
  it('throws on a known type with an unrecognized reason', () => {
    expect(() => decodeSagaEvent(badEvent(RefundRequestedSchema, create(RefundRequestedSchema, { ...ref, reason: 'NOPE' })))).toThrow(
      SagaCodecError,
    );
    expect(() => decodeSagaEvent(badEvent(RefundRequestedSchema, create(RefundRequestedSchema, ref)))).toThrow(SagaCodecError);
    expect(() => decodeSagaEvent(badEvent(PaymentFailedSchema, create(PaymentFailedSchema, { ...ref, reason: 'EXPIRED' })))).toThrow(
      SagaCodecError,
    );
    expect(() => decodeSagaEvent(badEvent(OrderFailedSchema, create(OrderFailedSchema, { ...ref, reason: 'X' })))).toThrow(
      SagaCodecError,
    );
  });

  it('decodes an old OrderConfirmed fact without seatIds to []', () => {
    const env = unpackEnvelope(packEnvelope(OrderConfirmedSchema, create(OrderConfirmedSchema, ref), meta).bytes);
    expect(decodeSagaEvent(env)).toEqual({ type: 'OrderConfirmed', ...ref, seatIds: [] });
  });

  it('returns undefined for an unknown type', () => {
    const env = { ...unpackEnvelope(encodeSagaEvent(events[0] as SagaEvent, meta).bytes), type: 'x.Unknown' } as Envelope;
    expect(decodeSagaEvent(env)).toBeUndefined();
  });
});

describe('PSP task codec', () => {
  it('ChargeTask round-trips and derives paymentId', () => {
    const task = { ...ref, paymentToken: 'tok_ok', amountCents: 9_900 };
    const env = unpackEnvelope(encodeChargeTask(task, meta).bytes);
    expect(decodeChargeTask(env)).toEqual(task);
    expect(env.type).toBe(ChargeTaskSchema.typeName);
    expect(unpackPayload(env, ChargeTaskSchema).paymentId).toBe('o-1');
  });
  it('RefundTask round-trips and carries refundId', () => {
    const task = { ...ref, reason: 'LATE_PAYMENT' as const };
    const env = unpackEnvelope(encodeRefundTask(task, meta).bytes);
    expect(decodeRefundTask(env)).toEqual(task);
    expect(env.type).toBe(RefundTaskSchema.typeName);
    expect(unpackPayload(env, RefundTaskSchema).refundId).toBe('o-1:refund:LATE_PAYMENT');
  });
  it('decode returns undefined for another type, throws on an empty reason', () => {
    expect(decodeChargeTask(unpackEnvelope(encodeRefundTask({ ...ref, reason: 'HOLD_LOST' }, meta).bytes))).toBeUndefined();
    const env = unpackEnvelope(packEnvelope(RefundTaskSchema, create(RefundTaskSchema, ref), meta).bytes);
    expect(() => decodeRefundTask(env)).toThrow(SagaCodecError);
  });
});

describe('id helpers', () => {
  it('paymentIdFor = orderId; refundIdFor = <order>:refund:<reason>', () => {
    expect(paymentIdFor('o-1')).toBe('o-1');
    expect(refundIdFor('o-1', 'HOLD_LOST')).toBe('o-1:refund:HOLD_LOST');
  });
});
