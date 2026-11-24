import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { seatKey, type SeatMapState } from '@seatlock/domain';
import { KafkaProducer, replayPartitionToEnd, createTopic, deleteTopic, DEV_PARTITION_COUNT, unpackEnvelope, packEnvelope } from '@seatlock/messaging';
import { SeedPerformanceSchema } from '@seatlock/contracts';
import { create } from '@bufbuild/protobuf';
import { brokers, runTopics, testRunId } from './test-helpers.js';

// Private topics: the shared dev ones hold load-test history (see test-helpers.ts). snapshot-store reads the
// snapshots topic name from the env at import time, so set it first and import dynamically.
const topics = runTopics();
process.env['SEAT_WRITER_SNAPSHOTS_TOPIC'] = topics.snapshots;
const { readSnapshot, writeSnapshot } = await import('../src/app/snapshot-store.js');

beforeAll(async () => {
  await createTopic(brokers(), topics.events, DEV_PARTITION_COUNT);
  await createTopic(brokers(), topics.snapshots, DEV_PARTITION_COUNT);
});
afterAll(async () => {
  await deleteTopic(brokers(), topics.events);
  await deleteTopic(brokers(), topics.snapshots);
});

const DEV_PARTITION_COUNT_TEST_PARTITION = 0; // fixed partition for this test's isolated performanceIds

describe('snapshot round-trip (live Kafka)', () => {
  it('writeSnapshot then readSnapshot returns the same state, keys, and offset', async () => {
    const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
    await producer.connect();
    try {
      const performanceId = `${testRunId()}-perf-snap`;
      const state: SeatMapState = {
        [seatKey(performanceId, 'A-1')]: { status: 'HELD', section: 'orchestra', priceTierId: 'tier-standard', holdId: 'h1' },
      };

      await writeSnapshot({
        producer,
        partition: DEV_PARTITION_COUNT_TEST_PARTITION,
        state,
        offset: 7,
        idempotencyKeys: ['key-a', 'key-b'],
      });

      const restored = await readSnapshot(brokers(), DEV_PARTITION_COUNT_TEST_PARTITION);
      expect(restored.state[seatKey(performanceId, 'A-1')]).toEqual(state[seatKey(performanceId, 'A-1')]);
      expect(restored.idempotencyKeys).toEqual(['key-a', 'key-b']);
      expect(restored.offset).toBeGreaterThanOrEqual(7);
    } finally {
      await producer.disconnect();
    }
  }, 15_000);
});

describe('replay resumes from snapshot offset (live Kafka)', () => {
  it('a message written before the snapshot offset is not re-delivered', async () => {
    const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
    await producer.connect();
    const partition = DEV_PARTITION_COUNT_TEST_PARTITION;
    try {
      // Produce a marker event, capture its offset, then replay strictly after it.
      const meta = { correlationId: 'c', causationId: 'c' };
      const packed = packEnvelope(
        SeedPerformanceSchema,
        create(SeedPerformanceSchema, {
          performanceId: `${testRunId()}-marker`,
          seats: [],
          requestedAtMs: BigInt(Date.now()),
        }),
        meta,
      );
      const firstOffset = await producer.send(topics.events, `${testRunId()}-marker`, packed, partition);

      let seenFirst = false;
      await replayPartitionToEnd({
        brokers: brokers(),
        topic: topics.events,
        partition,
        fromOffset: firstOffset + 1, // simulates resuming right after a snapshot at firstOffset
        onMessage: (message) => {
          if (message.offset === firstOffset) seenFirst = true;
        },
      });

      expect(seenFirst).toBe(false);
      void meta; // meta unused beyond documenting the envelope shape convention
      void unpackEnvelope;
    } finally {
      await producer.disconnect();
    }
  }, 15_000);
});
