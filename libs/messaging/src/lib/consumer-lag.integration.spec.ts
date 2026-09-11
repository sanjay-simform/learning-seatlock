// Live-Kafka integration test (testing.md layer 2 -- real broker, no mocks, no
// sleep-based waits). getConsumerLag has no pure-function seam worth isolating
// (it's three admin calls and a subtraction) so the admin calls themselves
// are the thing under test. Runs against a dedicated throwaway topic so it
// never reads real seatlock.events.v1 / seatlock.projector.seatmap state.

import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { AdminClient, KafkaConsumer } from './confluent-kafka.js';
import { KafkaProducer } from './kafka-producer.js';
import { packEnvelope } from './envelope.js';
import { getConsumerLag } from './consumer-lag.js';
import { create } from '@bufbuild/protobuf';
import { SeedPerformanceSchema } from '@seatlock/contracts';

// brokers()/testRunId() duplicate apps/seat-writer/test/test-helpers.ts on
// purpose: Nx tags forbid a type:infra lib test importing from a type:app's
// test directory (conventions.md's dependency table), and it's two lines --
// not worth a shared test-utils lib for.
function brokers(): string {
  return process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
}

function testRunId(): string {
  return process.env['TEST_RUN_ID'] ?? `local-${randomUUID().slice(0, 8)}`;
}

const topic = `seatlock.test.lag.${testRunId()}`;
const partition = 0;

function createTopic(): Promise<void> {
  const admin = AdminClient.create({ 'bootstrap.servers': brokers() });
  return new Promise((resolve, reject) => {
    admin.createTopic({ topic, num_partitions: 1, replication_factor: 1 }, (err) => {
      admin.disconnect();
      if (err) reject(err);
      else resolve();
    });
  });
}

function deleteTopic(): Promise<void> {
  const admin = AdminClient.create({ 'bootstrap.servers': brokers() });
  return new Promise((resolve) => {
    admin.deleteTopic(topic, () => {
      admin.disconnect();
      resolve();
    });
  });
}

function produce(count: number): Promise<void> {
  return (async () => {
    const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
    await producer.connect();
    const meta = { correlationId: 'c', causationId: 'c' };
    for (let i = 0; i < count; i++) {
      const packed = packEnvelope(
        SeedPerformanceSchema,
        create(SeedPerformanceSchema, { performanceId: `p-${i}`, seats: [], requestedAtMs: BigInt(Date.now()) }),
        meta,
      );
      await producer.send(topic, `p-${i}`, packed, partition);
    }
    await producer.disconnect();
  })();
}

describe('getConsumerLag', () => {
  beforeAll(async () => {
    await createTopic();
  }, 15_000);

  afterAll(async () => {
    await deleteTopic();
  }, 15_000);

  it('reports full lag for a group that has never committed', async () => {
    await produce(5);
    const groupId = `seatlock.test.lag-uncommitted.${randomUUID()}`;

    const result = await getConsumerLag({ brokers: brokers(), groupId, topic });

    expect(result.partitions).toEqual([{ partition: 0, highWaterMarkOffset: 5, committedOffset: 0, lag: 5 }]);
    expect(result.total).toBe(5);
  }, 20_000);

  it('reports remaining lag after a consumer commits partway through', async () => {
    await produce(3); // topic now has 8 messages total (5 + 3)
    const groupId = `seatlock.test.lag-partial.${randomUUID()}`;

    const consumer = new KafkaConsumer(
      { 'bootstrap.servers': brokers(), 'group.id': groupId, 'enable.auto.commit': false },
      {},
    );
    await new Promise<void>((resolve, reject) => {
      consumer.on('ready', () => resolve());
      consumer.on('event.error', reject);
      consumer.connect();
    });
    await new Promise<void>((resolve, reject) => {
      consumer.commitSync({ topic, partition, offset: 4, metadata: null });
      consumer.committed([{ topic, partition }], 10_000, (err) => (err ? reject(err) : resolve()));
    });
    await new Promise<void>((resolve) => consumer.disconnect(() => resolve()));

    const result = await getConsumerLag({ brokers: brokers(), groupId, topic });

    expect(result.partitions).toEqual([{ partition: 0, highWaterMarkOffset: 8, committedOffset: 4, lag: 4 }]);
    expect(result.total).toBe(4);
  }, 20_000);

  it('reports zero lag once the consumer has caught all the way up', async () => {
    // topic has 8 messages total (5 + 3) from the earlier tests in this file.
    const groupId = `seatlock.test.lag-caught-up.${randomUUID()}`;

    const consumer = new KafkaConsumer(
      { 'bootstrap.servers': brokers(), 'group.id': groupId, 'enable.auto.commit': false },
      {},
    );
    await new Promise<void>((resolve, reject) => {
      consumer.on('ready', () => resolve());
      consumer.on('event.error', reject);
      consumer.connect();
    });
    await new Promise<void>((resolve, reject) => {
      consumer.commitSync({ topic, partition, offset: 8, metadata: null });
      consumer.committed([{ topic, partition }], 10_000, (err) => (err ? reject(err) : resolve()));
    });
    await new Promise<void>((resolve) => consumer.disconnect(() => resolve()));

    const result = await getConsumerLag({ brokers: brokers(), groupId, topic });

    expect(result.partitions).toEqual([{ partition: 0, highWaterMarkOffset: 8, committedOffset: 8, lag: 0 }]);
    expect(result.total).toBe(0);
  }, 20_000);
});
