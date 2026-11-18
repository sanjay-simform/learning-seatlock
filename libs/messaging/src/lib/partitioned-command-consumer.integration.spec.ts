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
const SLOW_RESTORE_MS = 15_000; // the behaviour under test, not a wait for an effect

describe('PartitionedCommandConsumer against live Kafka', () => {
  beforeAll(async () => {
    await createTopic(brokers, topic, 1);
  }, 30_000);

  afterAll(async () => {
    await deleteConsumerGroup(brokers, groupId);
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
});
