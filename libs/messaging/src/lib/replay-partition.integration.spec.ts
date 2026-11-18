// Live-Kafka test for replayPartitionToEnd, on a throwaway TEST_RUN_ID-prefixed
// topic. The truncated-log case uses the admin DeleteRecords API to advance the
// log-start offset deterministically -- the same state delete-retention leaves
// behind, which is what made seat-writer's restore hang forever.

import { randomUUID } from 'node:crypto';
import { create } from '@bufbuild/protobuf';
import { SeedPerformanceSchema } from '@seatlock/contracts';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { AdminClient } from './confluent-kafka.js';
import { packEnvelope } from './envelope.js';
import { KafkaProducer } from './kafka-producer.js';
import { replayPartitionToEnd } from './replay-partition.js';
import { createTopic, deleteTopic } from './topic-admin.js';

const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
const runId = process.env['TEST_RUN_ID'] ?? `local-${randomUUID().slice(0, 8)}`;
const emptyTopic = `seatlock.test.replay.${runId}.empty`;
const topic = `seatlock.test.replay.${runId}.truncated`;
const liveTopic = `seatlock.test.replay.${runId}.live`;
const TOTAL = 5;
const TRUNCATE_TO = 3;
const DEADLINE_MS = 10_000;

/** Fails fast with a clear message instead of waiting for the vitest timeout. */
function withDeadline<T>(promise: Promise<T>): Promise<T> {
  let timer: NodeJS.Timeout | undefined;
  const deadline = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`replayPartitionToEnd still pending after ${DEADLINE_MS}ms (hung)`)), DEADLINE_MS);
  });
  return Promise.race([promise, deadline]).finally(() => clearTimeout(timer));
}

async function replayOffsets(target: string, fromOffset: number): Promise<number[]> {
  const offsets: number[] = [];
  await withDeadline(
    replayPartitionToEnd({ brokers, topic: target, partition: 0, fromOffset, onMessage: (m) => offsets.push(m.offset) }),
  );
  return offsets;
}

async function produce(count: number): Promise<void> {
  const producer = new KafkaProducer({ 'bootstrap.servers': brokers });
  await producer.connect();
  try {
    for (let i = 0; i < count; i++) {
      const msg = create(SeedPerformanceSchema, { performanceId: `p-${i}`, seats: [], requestedAtMs: 0n });
      await producer.send(topic, `p-${i}`, packEnvelope(SeedPerformanceSchema, msg, { correlationId: 'c', causationId: 'c' }), 0);
    }
  } finally {
    await producer.disconnect();
  }
}

function deleteRecordsBefore(offset: number): Promise<void> {
  const admin = AdminClient.create({ 'bootstrap.servers': brokers });
  return new Promise((resolve, reject) => {
    admin.deleteRecords([{ topic, partition: 0, offset }], { operationTimeout: 10_000 }, (err, results) => {
      admin.disconnect();
      const failure = err ?? results.find((r) => r.error)?.error;
      if (failure) reject(failure);
      else resolve();
    });
  });
}

describe('replayPartitionToEnd against live Kafka', () => {
  beforeAll(async () => {
    await createTopic(brokers, emptyTopic, 1);
    await createTopic(brokers, topic, 1);
    await createTopic(brokers, liveTopic, 1);
    await produce(TOTAL);
  }, 30_000);

  afterAll(async () => {
    await deleteTopic(brokers, emptyTopic);
    await deleteTopic(brokers, topic);
    await deleteTopic(brokers, liveTopic);
  }, 30_000);

  it('resolves with nothing for a brand-new empty partition from 0 (low == high == 0)', async () => {
    expect(await replayOffsets(emptyTopic, 0)).toEqual([]);
  }, 20_000);

  it('delivers every message from 0 on an untruncated log', async () => {
    expect(await replayOffsets(topic, 0)).toEqual([0, 1, 2, 3, 4]);
  }, 20_000);

  it('resolves immediately when fromOffset == high watermark', async () => {
    expect(await replayOffsets(topic, TOTAL)).toEqual([]);
  }, 20_000);

  describe(`after DeleteRecords advances log start to ${TRUNCATE_TO}`, () => {
    beforeAll(async () => {
      await deleteRecordsBefore(TRUNCATE_TO);
    }, 20_000);

    it('REJECTS (does not hang) when fromOffset is below log start', async () => {
      await expect(replayOffsets(topic, 0)).rejects.toThrow(
        new RegExp(`${topic.replaceAll('.', '\\.')} partition 0: fromOffset 0 < log-start offset ${TRUNCATE_TO}`),
      );
    }, 20_000);

    it('still delivers the remainder when fromOffset == log start', async () => {
      expect(await replayOffsets(topic, TRUNCATE_TO)).toEqual([3, 4]);
    }, 20_000);
  });

  // Seat-writer restores while api-gateway keeps appending; replay must still
  // stop at the watermark it captured and settle. Repeated because the hang it
  // guards against was intermittent (disconnect() never called back).
  it('settles every time while a producer keeps appending to the partition', async () => {
    const producer = new KafkaProducer({ 'bootstrap.servers': brokers });
    await producer.connect();
    const msg = create(SeedPerformanceSchema, { performanceId: 'live', seats: [], requestedAtMs: 0n });
    const packed = packEnvelope(SeedPerformanceSchema, msg, { correlationId: 'c', causationId: 'c' });
    let appending = true;
    const appender = (async () => {
      while (appending) await producer.send(liveTopic, 'live', packed, 0);
    })();
    try {
      await producer.send(liveTopic, 'live', packed, 0);
      for (let i = 0; i < 40; i++) {
        const offsets = await replayOffsets(liveTopic, 0);
        expect(offsets.length, `call ${i}`).toBeGreaterThan(0);
        expect(offsets, `call ${i}: contiguous from 0`).toEqual(offsets.map((_, n) => n));
      }
    } finally {
      appending = false;
      await appender;
      await producer.disconnect();
    }
  }, 120_000);
});
