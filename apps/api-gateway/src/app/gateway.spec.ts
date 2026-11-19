import 'reflect-metadata';
import { BadRequestException, NotFoundException } from '@nestjs/common';
import { plainToInstance } from 'class-transformer';
import { of } from 'rxjs';
import { validate } from 'class-validator';
import { describe, expect, it } from 'vitest';
import { decodeSagaCommand } from '@seatlock/checkout-codec';
import { SAGA_COMMANDS_TOPIC, COMMANDS_TOPIC, DEV_PARTITION_COUNT, partitionForKey, unpackEnvelope } from '@seatlock/messaging';
import { idempotencyKeyForHoldSeats } from '@seatlock/seat-map-codec';
import { CommandProducerService } from './command-producer.service.js';
import { CreateOrderDto } from './create-order.dto.js';
import { mintHold } from './hold-id.js';
import type { OrderQueryService, OrderView } from './order-query.service.js';
import { OrdersController } from './orders.controller.js';
import { ParseSafeIdPipe } from './safe-id.pipe.js';
import { SeatsController } from './seats.controller.js';
import type { SeatmapQueryService } from './seatmap-query.service.js';

interface Emitted { topic: string; msg: { key: string; value: Buffer; partition: number } }

function fakeProducer() {
  const emitted: Emitted[] = [];
  const client = { emit: (topic: string, msg: Emitted['msg']) => { emitted.push({ topic, msg }); return of(undefined); } };
  return { emitted, svc: new CommandProducerService(client as never) };
}

describe('ParseSafeIdPipe', () => {
  const pipe = new ParseSafeIdPipe();
  it('accepts normal ids and uuidv7', () => {
    expect(pipe.transform('perf-1')).toBe('perf-1');
    expect(pipe.transform('0192f3a0-7b1c-7000-8000-000000000001')).toBeTruthy();
  });
  it.each(['p1::x', '', '-a', 'a/b', 'a b', 'x'.repeat(65)])('rejects %j', (v) => {
    expect(() => pipe.transform(v)).toThrow(BadRequestException);
  });
});

describe('CreateOrderDto', () => {
  const errs = (o: object) => validate(plainToInstance(CreateOrderDto, o));
  const ok = { holdId: 'h', paymentToken: 'tok_ok', amountCents: 100 };
  it('accepts valid', async () => expect(await errs(ok)).toHaveLength(0));
  it.each([
    { ...ok, holdId: '' }, { ...ok, holdId: 'x'.repeat(201) },
    { ...ok, paymentToken: 'bad token!' }, { ...ok, paymentToken: 'a'.repeat(101) },
    { ...ok, amountCents: 0 }, { ...ok, amountCents: 1.5 }, { ...ok, amountCents: 100_000_001 },
  ])('rejects %j', async (o) => expect((await errs(o)).length).toBeGreaterThan(0));
});

describe('mintHold', () => {
  it('derives a stable holdId from the key', () => {
    const a = mintHold('p', 'k1');
    expect(a).toEqual(mintHold('p', 'k1'));
    expect(a.idempotencyKey).toBe('k1');
    expect(a.holdId).toMatch(/^hold-[0-9a-f]{32}$/);
    expect(mintHold('q', 'k1').holdId).not.toBe(a.holdId);
  });
  it('mints unique ids without a key', () => {
    const a = mintHold('p', undefined);
    expect(a.idempotencyKey).toBe(a.holdId);
    expect(mintHold('p', undefined).holdId).not.toBe(a.holdId);
  });
});

describe('CommandProducerService.sendSagaCommand', () => {
  it('produces StartCheckout to the saga topic on partitionForKey(performanceId)', async () => {
    const { emitted, svc } = fakeProducer();
    await svc.sendSagaCommand(
      { type: 'StartCheckout', orderId: 'o1', performanceId: 'perf-9', holdId: 'h', paymentToken: 'tok', amountCents: 500 },
      { correlationId: 'c', causationId: 'c' },
    );
    const [e] = emitted;
    expect(e?.topic).toBe(SAGA_COMMANDS_TOPIC);
    expect(e?.msg.key).toBe('perf-9');
    expect(e?.msg.partition).toBe(partitionForKey('perf-9', DEV_PARTITION_COUNT));
    expect(decodeSagaCommand(unpackEnvelope(e!.msg.value))).toMatchObject({ type: 'StartCheckout', orderId: 'o1', amountCents: 500 });
  });
});

describe('SeatsController.holdSeats', () => {
  const run = async (key?: string) => {
    const { emitted, svc } = fakeProducer();
    const c = new SeatsController(svc, {} as SeatmapQueryService);
    const res = await c.holdSeats('perf-1', { seatIds: ['A-1'] }, key);
    const env = unpackEnvelope(emitted[0]!.msg.value);
    return { res, topic: emitted[0]!.topic, idem: idempotencyKeyForHoldSeats(env) };
  };
  it('replayed Idempotency-Key -> same holdId and idempotency key', async () => {
    const a = await run('abc');
    const b = await run('abc');
    expect(a.res.holdId).toBe(b.res.holdId);
    expect(a.idem).toBe('abc');
    expect(a.topic).toBe(COMMANDS_TOPIC);
  });
  it('no key -> unique holdId, idempotency key = holdId', async () => {
    const a = await run();
    expect(a.idem).toBe(a.res.holdId);
    expect((await run()).res.holdId).not.toBe(a.res.holdId);
  });
  it('rejects an over-long key', async () => {
    await expect(run('x'.repeat(201))).rejects.toBeInstanceOf(BadRequestException);
  });
});

describe('OrdersController', () => {
  const view: OrderView = { orderId: 'o', status: 'PAID', performanceId: 'p', holdId: 'h', updatedAtMs: 1 };
  const mk = (found: boolean) => {
    const { emitted, svc } = fakeProducer();
    return { emitted, c: new OrdersController(svc, { getOrder: async () => (found ? view : undefined) } as unknown as OrderQueryService) };
  };
  it('createOrder -> 202 body with orderId, StartCheckout on saga topic', async () => {
    const { c, emitted } = mk(true);
    const res = await c.createOrder('perf-1', { holdId: 'h', paymentToken: 'tok', amountCents: 5 });
    expect(res.accepted).toBe(true);
    expect(emitted[0]?.topic).toBe(SAGA_COMMANDS_TOPIC);
    expect(decodeSagaCommand(unpackEnvelope(emitted[0]!.msg.value))).toMatchObject({ orderId: res.orderId });
  });
  it('cancel -> CancelPerformance on commands topic', async () => {
    const { c, emitted } = mk(true);
    expect((await c.cancelPerformance('perf-1')).accepted).toBe(true);
    expect(emitted[0]?.topic).toBe(COMMANDS_TOPIC);
    expect(emitted[0]?.msg.key).toBe('perf-1');
  });
  it('getOrder 200 / 404', async () => {
    expect(await mk(true).c.getOrder('o')).toEqual(view);
    await expect(mk(false).c.getOrder('o')).rejects.toBeInstanceOf(NotFoundException);
  });
});
