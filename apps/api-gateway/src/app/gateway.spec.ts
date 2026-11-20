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
import { SeatmapQueryService } from './seatmap-query.service.js';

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
  it('same performance + key -> same holdId; different key/performance -> different', () => {
    const a = mintHold('p', 'k1').holdId;
    expect(a).toBe(mintHold('p', 'k1').holdId);
    expect(a).toMatch(/^hold-[0-9a-f]{32}$/);
    expect(mintHold('q', 'k1').holdId).not.toBe(a);
    expect(mintHold('p', 'k2').holdId).not.toBe(a);
  });
  it('mints unique ids without a key', () => {
    expect(mintHold('p', undefined).holdId).not.toBe(mintHold('p', undefined).holdId);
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
  const run = async (perf: string, key?: string) => {
    const { emitted, svc } = fakeProducer();
    const c = new SeatsController(svc, {} as SeatmapQueryService, { enabled: false });
    const res = await c.holdSeats(perf, { seatIds: ['A-1'] }, key);
    const idem = idempotencyKeyForHoldSeats(unpackEnvelope(emitted[0]!.msg.value));
    return { res, topic: emitted[0]!.topic, idem };
  };
  it('same performance + header -> same holdId and same wire key (== holdId)', async () => {
    const a = await run('perf-1', 'abc');
    const b = await run('perf-1', 'abc');
    expect(a.res.holdId).toBe(b.res.holdId);
    expect(a.idem).toBe(b.idem);
    expect(a.idem).toBe(a.res.holdId);
    expect(a.topic).toBe(COMMANDS_TOPIC);
  });
  it('different performance or header never share a wire key', async () => {
    const keys = [await run('perf-1', 'abc'), await run('perf-2', 'abc'), await run('perf-1', 'abd')].map((r) => r.idem);
    expect(new Set(keys).size).toBe(3);
  });
  it('no header -> unique holdId, wire key = holdId', async () => {
    const a = await run('perf-1');
    expect(a.idem).toBe(a.res.holdId);
    expect((await run('perf-1')).res.holdId).not.toBe(a.res.holdId);
  });
  it('rejects an over-long key', async () => {
    await expect(run('perf-1', 'x'.repeat(201))).rejects.toBeInstanceOf(BadRequestException);
  });
});

describe('GET seatmap', () => {
  it('response never carries holdId (checkout capability)', async () => {
    const hash = { 'A-1.status': 'HELD', 'A-1.section': 's', 'A-1.priceTierId': 't', 'A-1.holdId': 'secret-hold' };
    // Real service, fake Redis: Object.create skips the constructor's Redis client.
    const query = Object.assign(Object.create(SeatmapQueryService.prototype), {
      redis: { hgetall: async () => hash },
    }) as SeatmapQueryService;
    const res = await new SeatsController(fakeProducer().svc, query, { enabled: false }).getSeatMap('perf-1');
    expect(res.seats).toEqual([{ seatId: 'A-1', section: 's', priceTierId: 't', status: 'HELD' }]);
    expect(JSON.stringify(res)).not.toContain('secret-hold');
  });
});

describe('GET performances', () => {
  it('SCANs seatmap keys and returns status counts, never holdId', async () => {
    const hashes: Record<string, Record<string, string>> = {
      'seatmap:p1': { 'A-1.status': 'HELD', 'A-1.section': 's', 'A-1.priceTierId': 't', 'A-1.holdId': 'secret', 'A-2.status': 'AVAILABLE', 'A-2.section': 's', 'A-2.priceTierId': 't' },
    };
    const query = Object.assign(Object.create(SeatmapQueryService.prototype), {
      redis: {
        scan: async () => ['0', ['seatmap:p1']],
        hgetall: async (k: string) => hashes[k] ?? {},
      },
    }) as SeatmapQueryService;
    const res = await new SeatsController(fakeProducer().svc, query, { enabled: false }).list();
    expect(res.performances).toEqual([{ performanceId: 'p1', total: 2, available: 1, held: 1, sold: 0, cancelled: 0 }]);
    expect(JSON.stringify(res)).not.toContain('secret');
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
