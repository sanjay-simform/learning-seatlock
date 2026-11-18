// Live-Kafka proof that the writer's short session timeout (6s) is safe against a
// slow restorePartition(): assign() is deferred until restore finishes, so if the
// member stopped heartbeating meanwhile it would be evicted, reassigned and
// restore again -- forever. A restore 2.5x the session must instead complete
// exactly once with no revoke, then serve. Also covers stop(): the close-time
// revoke runs (and finishes) before stop() resolves.

import { randomUUID } from 'node:crypto';
import { create } from '@bufbuild/protobuf';
import { SeedPerformanceSchema } from '@seatlock/contracts';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { deleteConsumerGroup } from './delete-consumer-group.js';
import { packEnvelope } from './envelope.js';
import { KafkaProducer } from './kafka-producer.js';
import { PartitionedCommandConsumer } from './partitioned-command-consumer.js';
import { createTopic, deleteTopic } from './topic-admin.js';

const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
const runId = process.env['TEST_RUN_ID'] ?? `local-${randomUUID().slice(0, 8)}`;
const topic = `seatlock.test.pcc.${runId}`;
const groupId = topic;
const loadGroupId = `${topic}.load`;
const SLOW_RESTORE_MS = 15_000; // the behaviour under test, not a wait for an effect

describe('PartitionedCommandConsumer against live Kafka', () => {
  beforeAll(async () => {
    await createTopic(brokers, topic, 1);
  }, 30_000);

  afterAll(async () => {
    await deleteConsumerGroup(brokers, groupId);
    await deleteConsumerGroup(brokers, loadGroupId);
    await deleteTopic(brokers, topic);
  }, 30_000);

  it('survives a restore longer than the session timeout, then serves; stop() runs the revoke', async () => {
    const restores: number[] = [];
    const revokes: number[][] = [];
    let revokeFinished = false;
    let delivered!: () => void;
    const gotMessage = new Promise<void>((resolve) => (delivered = resolve));

    const consumer = new PartitionedCommandConsumer({
      brokers,
      groupId,
      topic,
      restorePartition: async (partition) => {
        restores.push(partition);
        await new Promise((r) => setTimeout(r, SLOW_RESTORE_MS));
      },
      onMessage: async () => delivered(),
      onPartitionsRevoked: async (partitions) => {
        revokes.push([...partitions]);
        await new Promise((r) => setImmediate(r));
        revokeFinished = true;
      },
    });

    const producer = new KafkaProducer({ 'bootstrap.servers': brokers });
    await producer.connect();
    try {
      await consumer.start();
      const msg = create(SeedPerformanceSchema, { performanceId: 'p', seats: [], requestedAtMs: 0n });
      await producer.send(topic, 'p', packEnvelope(SeedPerformanceSchema, msg, { correlationId: 'c', causationId: 'c' }), 0);

      let timer: NodeJS.Timeout | undefined;
      await Promise.race([
        gotMessage,
        new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error('no message delivered within 40s (evicted mid-restore?)')), 40_000);
        }),
      ]).finally(() => clearTimeout(timer));

      expect(restores).toEqual([0]); // restored once: never evicted and reassigned
      expect(revokes).toEqual([]);
    } finally {
      await consumer.stop();
      await producer.disconnect();
    }

    expect(revokes).toEqual([[0]]);
    expect(revokeFinished).toBe(true);
  }, 60_000);

  // SIGTERM arrives while api-gateway keeps producing: stop() disconnects a
  // flowing-mode consumer under live appends -- the condition that hung replay's
  // disconnect (replay-partition.integration.spec.ts). It must still settle.
  it('stop() settles and runs the revoke while a producer keeps appending', async () => {
    let handled = 0;
    let revoked: readonly number[] | undefined;
    let reached!: () => void;
    const twentyHandled = new Promise<void>((resolve) => (reached = resolve));
    const consumer = new PartitionedCommandConsumer({
      brokers,
      groupId: loadGroupId,
      topic,
      restorePartition: async () => undefined,
      onMessage: async () => {
        if (++handled === 20) reached();
      },
      onPartitionsRevoked: (partitions) => {
        revoked = partitions;
      },
    });

    const producer = new KafkaProducer({ 'bootstrap.servers': brokers });
    await producer.connect();
    const msg = create(SeedPerformanceSchema, { performanceId: 'p', seats: [], requestedAtMs: 0n });
    const packed = packEnvelope(SeedPerformanceSchema, msg, { correlationId: 'c', causationId: 'c' });
    let appending = true;
    const appender = (async () => {
      while (appending) await producer.send(topic, 'p', packed, 0);
    })();
    try {
      await consumer.start();
      await withDeadline(twentyHandled, 30_000, '20 messages handled');
      await withDeadline(consumer.stop(), 10_000, 'stop() under live appends');
      expect(revoked).toEqual([0]);
    } finally {
      appending = false;
      await appender;
      await producer.disconnect();
    }
  }, 60_000);
});

function withDeadline<T>(promise: Promise<T>, ms: number, what: string): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const deadline = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`${what}: still pending after ${ms}ms (hung)`)), ms);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

// Phase 5 workflow: one group over two co-partitioned topics. Ownership,
// restore and revoke are per partition NUMBER; partition p of both topics must
// live on one member (range assignor), restored once, before either is served.
describe('PartitionedCommandConsumer with multiple topics against live Kafka', () => {
  const PARTITIONS = 3;
  const PER_TOPIC_PARTITION = 4;
  const topicA = `seatlock.test.pcc-multi-a.${runId}`;
  const topicB = `seatlock.test.pcc-multi-b.${runId}`;
  const multiGroupId = `seatlock.test.pcc-multi.${runId}`;
  const msg = create(SeedPerformanceSchema, { performanceId: 'p', seats: [], requestedAtMs: 0n });
  const packed = packEnvelope(SeedPerformanceSchema, msg, { correlationId: 'c', causationId: 'c' });

  type Entry =
    | { member: string; kind: 'restore'; partition: number }
    | { member: string; kind: 'revoke'; partitions: readonly number[] }
    | { member: string; kind: 'message'; topic: string; partition: number; offset: number };
  const log: Entry[] = [];
  const messages = (): Extract<Entry, { kind: 'message' }>[] =>
    log.filter((e): e is Extract<Entry, { kind: 'message' }> => e.kind === 'message');

  let inFlight = 0;
  let maxInFlight = 0;
  function member(name: string): PartitionedCommandConsumer {
    return new PartitionedCommandConsumer({
      brokers,
      groupId: multiGroupId,
      topics: [topicA, topicB],
      restorePartition: async (partition) => {
        log.push({ member: name, kind: 'restore', partition });
      },
      onMessage: async (m) => {
        maxInFlight = Math.max(maxInFlight, ++inFlight);
        log.push({ member: name, kind: 'message', topic: m.topic, partition: m.partition, offset: m.offset });
        await new Promise((r) => setImmediate(r));
        inFlight--;
      },
      onPartitionsRevoked: (partitions) => {
        log.push({ member: name, kind: 'revoke', partitions });
      },
    });
  }

  /** Replays the log: what each member owns now, asserting the invariants on the way. */
  function owned(): Map<string, Set<number>> {
    const owner = new Map<string, Set<number>>();
    const of = (m: string): Set<number> => {
      const set = owner.get(m) ?? new Set<number>();
      owner.set(m, set);
      return set;
    };
    for (const e of log) {
      if (e.kind === 'restore') {
        expect(of(e.member).has(e.partition), `${e.member} restored ${e.partition} twice`).toBe(false);
        of(e.member).add(e.partition);
      } else if (e.kind === 'revoke') {
        expect(new Set(e.partitions).size, `duplicate number in revoke ${e.partitions}`).toBe(e.partitions.length);
        expect([...e.partitions].sort()).toEqual([...of(e.member)].sort());
        of(e.member).clear();
      } else {
        expect(of(e.member).has(e.partition), `${e.member} got ${e.topic}/${e.partition} before restoring it`).toBe(true);
      }
    }
    return owner;
  }

  async function produceRound(producer: KafkaProducer): Promise<void> {
    for (let p = 0; p < PARTITIONS; p++)
      for (let i = 0; i < PER_TOPIC_PARTITION; i++)
        for (const t of [topicA, topicB]) await producer.send(t, `k${p}`, packed, p);
  }

  async function until(what: string, condition: () => boolean, ms = 45_000): Promise<void> {
    const deadline = Date.now() + ms;
    while (!condition()) {
      if (Date.now() > deadline) throw new Error(`${what}: not reached within ${ms}ms`);
      await new Promise((r) => setTimeout(r, 50)); // poll interval, not a wait for an effect
    }
  }

  beforeAll(async () => {
    await createTopic(brokers, topicA, PARTITIONS);
    await createTopic(brokers, topicB, PARTITIONS);
  }, 30_000);

  afterAll(async () => {
    await deleteConsumerGroup(brokers, multiGroupId);
    await deleteTopic(brokers, topicA);
    await deleteTopic(brokers, topicB);
  }, 30_000);

  it('rejects options without exactly one of topic / topics', () => {
    const base = { brokers, groupId: multiGroupId, restorePartition: async () => undefined, onMessage: async () => undefined };
    expect(() => new PartitionedCommandConsumer(base)).toThrow(/exactly one/);
    expect(() => new PartitionedCommandConsumer({ ...base, topics: [] })).toThrow(/exactly one/);
    expect(() => new PartitionedCommandConsumer({ ...base, topic: topicA, topics: [topicB] })).toThrow(/exactly one/);
  });

  it('start() rejects topics whose partition counts differ', async () => {
    const odd = `seatlock.test.pcc-multi-odd.${runId}`;
    await createTopic(brokers, odd, PARTITIONS + 1);
    try {
      const c = new PartitionedCommandConsumer({
        brokers,
        groupId: `${multiGroupId}.odd`,
        topics: [topicA, odd],
        restorePartition: async () => undefined,
        onMessage: async () => undefined,
      });
      await expect(c.start()).rejects.toThrow(/same partition count .*=3, .*=4/);
    } finally {
      await deleteTopic(brokers, odd);
    }
  }, 30_000);

  it('co-assigns partition p of both topics, restores once per number, survives a member leaving, commits', async () => {
    const producer = new KafkaProducer({ 'bootstrap.servers': brokers });
    await producer.connect();
    const running = new Set<PartitionedCommandConsumer>();
    const join = async (name: string): Promise<PartitionedCommandConsumer> => {
      const c = member(name);
      running.add(c);
      await c.start();
      return c;
    };
    const leave = async (c: PartitionedCommandConsumer): Promise<void> => {
      running.delete(c);
      await c.stop();
    };
    const all = Array.from({ length: PARTITIONS }, (_, p) => p);
    const perRound = PARTITIONS * PER_TOPIC_PARTITION * 2;
    try {
      // Both members in, group settled: every number owned, by both, disjointly.
      const m1 = await join('m1');
      const m2 = await join('m2');
      await until('two-member assignment', () => {
        const o = owned();
        const [a, b] = [o.get('m1') ?? new Set(), o.get('m2') ?? new Set()];
        return a.size > 0 && b.size > 0 && a.size + b.size === PARTITIONS && new Set([...a, ...b]).size === PARTITIONS;
      });
      const before = owned();

      // (a) every message for p, from either topic, lands on p's owner.
      await produceRound(producer);
      await until('round 1 handled', () => messages().length === perRound);
      for (const e of messages()) expect(before.get(e.member)?.has(e.partition)).toBe(true);
      for (const p of all) {
        expect(new Set(messages().filter((e) => e.partition === p).map((e) => e.member)).size).toBe(1);
        for (const t of [topicA, topicB])
          expect(messages().filter((e) => e.partition === p && e.topic === t)).toHaveLength(PER_TOPIC_PARTITION);
      }

      // (c) m2 leaves gracefully: its numbers revoked once each, m1 restores and takes over.
      await leave(m2);
      expect(log.filter((e) => e.member === 'm2' && e.kind === 'revoke').at(-1)).toEqual({
        member: 'm2',
        kind: 'revoke',
        partitions: expect.arrayContaining([...(before.get('m2') ?? [])]),
      });
      await until('m1 owns every partition', () => owned().get('m1')?.size === PARTITIONS);
      await produceRound(producer);
      await until('round 2 handled', () => messages().length === 2 * perRound);
      expect(messages().slice(perRound).every((e) => e.member === 'm1')).toBe(true);

      // (d) committed offsets are not redelivered to a fresh member.
      await leave(m1);
      await join('m3');
      for (let p = 0; p < PARTITIONS; p++) for (const t of [topicA, topicB]) await producer.send(t, `k${p}`, packed, p);
      await until('sentinels handled', () => messages().filter((e) => e.member === 'm3').length === PARTITIONS * 2);
      expect(messages().filter((e) => e.member === 'm3').every((e) => e.offset === 2 * PER_TOPIC_PARTITION)).toBe(true);

      // No loss, no duplicate, per-(topic,partition) order kept, handler never concurrent.
      owned(); // replays the whole log through the restore/revoke/ownership invariants
      for (const t of [topicA, topicB])
        for (const p of all)
          expect(messages().filter((e) => e.topic === t && e.partition === p).map((e) => e.offset)).toEqual(
            Array.from({ length: 2 * PER_TOPIC_PARTITION + 1 }, (_, i) => i),
          );
      expect(maxInFlight).toBe(1);
    } finally {
      for (const c of running) await c.stop();
      await producer.disconnect();
    }
  }, 120_000);
});
