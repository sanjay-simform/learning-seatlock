// EventConsumer against a faked librdkafka. Backpressure is the point (Phase 9): flowing mode buffered a whole
// 450k-event backlog in memory and the projector died of heap exhaustion. The live behaviour (real broker,
// commits, rebuild from zero) is covered by apps/projector/test/independent-projections.integration.spec.ts.
import { beforeEach, describe, expect, it, vi } from 'vitest';
import type { Message } from '@confluentinc/kafka-javascript';

const fake = vi.hoisted(() => {
  class FakeConsumer {
    static last: FakeConsumer;
    readonly batches: Message[][] = [];
    readonly commitCalls: { sync: boolean; offsets: { offset: number }[] }[] = [];
    consumeCalls = 0;
    private readyFn: (() => void) | undefined;
    constructor() {
      FakeConsumer.last = this;
    }
    once(event: string, fn: () => void): void {
      if (event === 'ready') this.readyFn = fn;
    }
    connect(): void {
      setImmediate(() => this.readyFn?.());
    }
    subscribe(): void {
      // no-op
    }
    setDefaultConsumeTimeout(): void {
      // no-op
    }
    consume(_n: number, cb: (err: null, batch: Message[]) => void): void {
      this.consumeCalls++;
      const batch = this.batches.shift();
      if (batch) setImmediate(() => cb(null, batch));
      else setTimeout(() => cb(null, []), 1);
    }
    commit(offsets: { offset: number }[]): void {
      this.commitCalls.push({ sync: false, offsets });
    }
    commitSync(offsets: { offset: number }[]): void {
      this.commitCalls.push({ sync: true, offsets });
    }
    disconnect(cb: () => void): void {
      setImmediate(cb);
    }
  }
  return { FakeConsumer };
});

vi.mock('./confluent-kafka.js', () => ({ KafkaConsumer: fake.FakeConsumer }));

import { EventConsumer } from './event-consumer.js';

const message = (offset: number): Message => ({ topic: 'events', partition: 0, offset, value: Buffer.from(''), size: 0 });

describe('EventConsumer (faked librdkafka)', () => {
  let handled: number[];
  let gate: { promise: Promise<void>; resolve: () => void } | undefined;
  let consumer: EventConsumer;

  beforeEach(async () => {
    handled = [];
    gate = undefined;
    consumer = new EventConsumer({
      brokers: 'x',
      groupId: 'g',
      topic: 'events',
      onMessage: async (m) => {
        handled.push(m.offset);
        await gate?.promise;
      },
    });
  });

  it('does not fetch the next batch until the current one is handled, in order', async () => {
    let release!: () => void;
    gate = { promise: new Promise<void>((r) => (release = r)), resolve: () => release() };
    const kafka = fake.FakeConsumer.last;
    kafka.batches.push([message(0), message(1)], [message(2)]);
    await consumer.start();
    await vi.waitFor(() => expect(handled).toEqual([0])); // first message is in its handler
    const callsWhileBlocked = kafka.consumeCalls;
    await new Promise((r) => setTimeout(r, 50));
    expect(kafka.consumeCalls).toBe(callsWhileBlocked); // no further fetch while the handler is pending
    expect(handled).toEqual([0]); // message 1 is not started concurrently
    gate = undefined;
    release();
    await vi.waitFor(() => expect(handled).toEqual([0, 1, 2]));
    await consumer.stop();
  });

  it('coalesces commits (latest offset) and flushes the pending one synchronously on stop', async () => {
    const kafka = fake.FakeConsumer.last;
    kafka.batches.push(Array.from({ length: 50 }, (_, i) => message(i)));
    await consumer.start();
    await vi.waitFor(() => expect(handled.length).toBe(50));
    expect(kafka.commitCalls.length).toBeLessThanOrEqual(1); // nothing per message
    await vi.waitFor(() => expect(kafka.commitCalls.length).toBe(1));
    expect(kafka.commitCalls[0]).toEqual({ sync: false, offsets: [{ topic: 'events', partition: 0, offset: 50 }] });
    kafka.batches.push([message(50)]);
    await vi.waitFor(() => expect(handled.length).toBe(51));
    await consumer.stop();
    expect(kafka.commitCalls.at(-1)).toEqual({ sync: true, offsets: [{ topic: 'events', partition: 0, offset: 51 }] });
  });
});
