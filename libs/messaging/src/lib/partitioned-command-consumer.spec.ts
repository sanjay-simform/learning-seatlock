// Rebalance races that a live broker cannot trigger on cue: librdkafka is faked
// so the test fires assign/revoke callbacks exactly mid-restore / mid-handler.
// The live behaviour (co-assignment, commits, leave) is in the .integration spec.

import type { Assignment, Message } from '@confluentinc/kafka-javascript';
import { beforeEach, describe, expect, it, vi } from 'vitest';
import { PartitionedCommandConsumer } from './partitioned-command-consumer.js';

const fake = vi.hoisted(() => {
  const ASSIGN = -175;
  const REVOKE = -174;
  class FakeConsumer {
    static last: FakeConsumer;
    readonly batches: Message[][] = [];
    readonly assigns: Assignment[][] = [];
    readonly commitCalls: { sync: boolean; offsets: { topic: string; partition: number; offset: number }[] }[] = [];
    unassigns = 0;
    consumeCalls = 0;
    /** When set, the next consume() stays in flight until the test calls it. */
    held: ((batch: Message[]) => void) | undefined;
    holdNext = false;
    private readyFn: (() => void) | undefined;
    constructor(private readonly config: { rebalance_cb: (err: { code: number }, a: Assignment[]) => void }) {
      FakeConsumer.last = this;
    }
    once(event: string, fn: () => void): void {
      if (event === 'ready') this.readyFn = fn;
    }
    connect(): void {
      setImmediate(() => this.readyFn?.());
    }
    subscribe(): void {
      // no-op: assignment is driven by rebalance()
    }
    setDefaultConsumeTimeout(): void {
      // no-op
    }
    consume(_n: number, cb: (err: null, batch: Message[]) => void): void {
      this.consumeCalls++;
      if (this.holdNext) {
        this.holdNext = false;
        this.held = (batch) => cb(null, batch);
        return;
      }
      const batch = this.batches.shift();
      if (batch) setImmediate(() => cb(null, batch));
      else setTimeout(() => cb(null, []), 1);
    }
    assign(a: Assignment[]): void {
      this.assigns.push(a);
    }
    unassign(): void {
      this.unassigns++;
    }
    commit(offsets: { topic: string; partition: number; offset: number }[]): void {
      this.commitCalls.push({ sync: false, offsets });
    }
    commitSync(offsets: { topic: string; partition: number; offset: number }[]): void {
      this.commitCalls.push({ sync: true, offsets });
    }
    disconnect(cb: () => void): void {
      setImmediate(cb);
    }
    rebalance(code: number, a: Assignment[]): void {
      this.config.rebalance_cb({ code }, a);
    }
  }
  return { FakeConsumer, ASSIGN, REVOKE };
});

vi.mock('./confluent-kafka.js', () => ({
  KafkaConsumer: fake.FakeConsumer,
  CODES: { ERRORS: { ERR__ASSIGN_PARTITIONS: fake.ASSIGN, ERR__REVOKE_PARTITIONS: fake.REVOKE } },
}));

const A = 'topic-a';
const B = 'topic-b';
const both: Assignment[] = [
  { topic: A, partition: 0 },
  { topic: B, partition: 0 },
];
const message = (offset: number): Message => ({ topic: A, partition: 0, offset, value: Buffer.from(''), size: 0 });

function deferred(): { promise: Promise<void>; resolve: () => void } {
  let resolve!: () => void;
  const promise = new Promise<void>((r) => (resolve = r));
  return { promise, resolve };
}

async function until(what: string, condition: () => boolean): Promise<void> {
  const deadline = Date.now() + 2_000;
  while (!condition()) {
    if (Date.now() > deadline) throw new Error(`${what}: not reached`);
    await new Promise((r) => setTimeout(r, 1));
  }
}

/** Lets every pending timer/immediate run a few rounds -- used only to assert something did NOT happen. */
const settle = (): Promise<void> => new Promise((r) => setTimeout(r, 30));

describe('PartitionedCommandConsumer rebalance races (faked librdkafka)', () => {
  let restores: number[];
  let revokes: (readonly number[])[];
  let handled: number[];
  let restoreGate: ReturnType<typeof deferred> | undefined;
  let handlerGate: ReturnType<typeof deferred> | undefined;
  let consumer: PartitionedCommandConsumer;

  beforeEach(async () => {
    restores = [];
    revokes = [];
    handled = [];
    restoreGate = undefined;
    handlerGate = undefined;
    consumer = new PartitionedCommandConsumer({
      brokers: 'unused',
      groupId: 'g',
      topic: A,
      restorePartition: async (p) => {
        restores.push(p);
        await restoreGate?.promise;
      },
      onMessage: async (m) => {
        handled.push(m.offset);
        const gate = handlerGate;
        handlerGate = undefined; // only the first message blocks
        await gate?.promise;
      },
      onPartitionsRevoked: (ps) => {
        revokes.push(ps);
      },
    });
    await consumer.start();
  });

  it('a revoke during a slow restore waits for it, and the stale restore never assigns', async () => {
    const kafka = fake.FakeConsumer.last;
    restoreGate = deferred();
    kafka.rebalance(fake.ASSIGN, both);
    await until('restore started', () => restores.length === 1);

    kafka.rebalance(fake.REVOKE, both);
    await settle();
    expect(revokes).toEqual([]); // never a revoke for a half-built partition

    restoreGate.resolve();
    await until('revoked', () => revokes.length === 1);
    expect(revokes).toEqual([[0]]);
    expect(kafka.unassigns).toBe(1);
    await settle();
    expect(kafka.assigns).toEqual([]); // stale generation: not served
    await consumer.stop();
  });

  it('a revoke waits for the in-flight handler; queued and post-revoke messages never run', async () => {
    const kafka = fake.FakeConsumer.last;
    kafka.rebalance(fake.ASSIGN, [{ topic: A, partition: 0 }]);
    await until('assigned', () => kafka.assigns.length === 1);

    handlerGate = deferred();
    const inFlight = handlerGate;
    kafka.batches.push([message(0), message(1)]);
    await until('first handler running', () => handled.length === 1);

    kafka.rebalance(fake.REVOKE, [{ topic: A, partition: 0 }]);
    kafka.batches.push([message(2)]); // fetched after the revoke callback, before unassign()
    await settle();
    expect(revokes).toEqual([]); // a snapshot must not run while a handler is mid-await

    inFlight.resolve();
    await until('revoked', () => revokes.length === 1);
    await until('post-revoke batch fetched', () => kafka.batches.length === 0);
    await settle();
    expect(handled).toEqual([0]);
    await until('offset committed', () => kafka.commitCalls.length > 0);
    expect(kafka.commitCalls.flatMap((c) => c.offsets.map((o) => o.offset))).toEqual([1]); // next offset to read: handled 0
    await consumer.stop();
  });

  // Found live: a consume() issued before the ASSIGN callback returns messages
  // fetched after assign(). They are current -- dropping them loses them.
  it('runs messages from a consume() that was in flight across the assign', async () => {
    const kafka = fake.FakeConsumer.last;
    kafka.holdNext = true;
    await until('consume in flight', () => kafka.held !== undefined);
    kafka.rebalance(fake.ASSIGN, [{ topic: A, partition: 0 }]);
    await until('assigned', () => kafka.assigns.length === 1);
    kafka.held?.([message(0)]);
    await until('handled', () => handled.length === 1);
    await until('offset committed', () => kafka.commitCalls.length > 0);
    expect(kafka.commitCalls.flatMap((c) => c.offsets.map((o) => o.offset))).toEqual([1]); // next offset to read: handled 0
    await consumer.stop();
  });

  // Phase 9: one OffsetCommit per command overran the single-node coordinator (commit RTT 6ms -> 15s,
  // heartbeats queued behind it, member dropped every ~60s). Commits must be coalesced.
  it('coalesces commits: many handled commands, one commit of the latest offset, synchronous flush on stop', async () => {
    const kafka = fake.FakeConsumer.last;
    kafka.rebalance(fake.ASSIGN, [{ topic: A, partition: 0 }]);
    await until('assigned', () => kafka.assigns.length === 1);
    kafka.batches.push(Array.from({ length: 50 }, (_, i) => message(i)));
    await until('all handled', () => handled.length === 50);
    expect(kafka.commitCalls.length).toBeLessThanOrEqual(1); // nothing per command
    await until('timer flush', () => kafka.commitCalls.length === 1);
    expect(kafka.commitCalls[0]).toEqual({ sync: false, offsets: [{ topic: A, partition: 0, offset: 50 }] });

    kafka.batches.push([message(50)]);
    await until('handled 51', () => handled.length === 51);
    await consumer.stop(); // flushes the still-pending offset synchronously, before disconnect
    expect(kafka.commitCalls.at(-1)).toEqual({ sync: true, offsets: [{ topic: A, partition: 0, offset: 51 }] });
  });

  it('does not fetch the next batch until the current one is handled', async () => {
    const kafka = fake.FakeConsumer.last;
    kafka.rebalance(fake.ASSIGN, [{ topic: A, partition: 0 }]);
    await until('assigned', () => kafka.assigns.length === 1);

    handlerGate = deferred();
    const inFlight = handlerGate;
    kafka.batches.push([message(0)]);
    await until('handler running', () => handled.length === 1);
    const calls = kafka.consumeCalls;
    await settle();
    expect(kafka.consumeCalls).toBe(calls);

    inFlight.resolve();
    await until('fetching again', () => kafka.consumeCalls > calls);
    await consumer.stop();
  });
});
