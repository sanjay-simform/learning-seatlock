// Live-Kafka proof that topicSpecs' configs actually land on the broker, via the
// same createTopics path ensureTopics uses — on throwaway TEST_RUN_ID-prefixed
// names, never the real seatlock.* topics.
//
// Read-back uses kafkajs's describeConfigs, read-only and test-only:
// @confluentinc/kafka-javascript 1.10 has no describeConfigs, and the broker
// CLI inside the container can't reach the advertised localhost:19092.

import { randomUUID } from 'node:crypto';
import { Kafka, ConfigResourceTypes, logLevel } from 'kafkajs';
import { afterAll, describe, expect, it } from 'vitest';
import { createTopics, topicSpecs } from './ensure-topics.js';
import { deleteTopic } from './topic-admin.js';

const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
const runId = process.env['TEST_RUN_ID'] ?? `local-${randomUUID().slice(0, 8)}`;

const specs = topicSpecs(1).map((spec) => ({ ...spec, topic: `seatlock.test.retention.${runId}.${spec.topic}` }));

async function describeTopicConfig(topic: string): Promise<Record<string, { value: string; isDefault: boolean }>> {
  const admin = new Kafka({ brokers: [brokers], logLevel: logLevel.NOTHING }).admin();
  await admin.connect();
  try {
    const result = await admin.describeConfigs({
      includeSynonyms: false,
      resources: [{ type: ConfigResourceTypes.TOPIC, name: topic, configNames: ['retention.ms', 'cleanup.policy', 'segment.ms', 'min.cleanable.dirty.ratio'] }],
    });
    const entries = result.resources[0]?.configEntries ?? [];
    return Object.fromEntries(entries.map((e) => [e.configName, { value: e.configValue, isDefault: e.isDefault }]));
  } finally {
    await admin.disconnect();
  }
}

describe('createTopics(topicSpecs) against live Kafka', () => {
  afterAll(async () => {
    for (const spec of specs) await deleteTopic(brokers, spec.topic);
  }, 30_000);

  it('lands explicit retention/cleanup configs on the broker', async () => {
    await createTopics(brokers, specs);
    const [commands, events, snapshots] = await Promise.all(specs.map((s) => describeTopicConfig(s.topic)));

    expect(events?.['retention.ms']).toEqual({ value: '-1', isDefault: false });
    expect(commands?.['retention.ms']).toEqual({ value: '604800000', isDefault: false });
    expect(snapshots?.['cleanup.policy']).toEqual({ value: 'compact', isDefault: false });
    // roll + clean early, or the compacted snapshots topic never compacts its one active segment
    expect(snapshots?.['segment.ms']).toEqual({ value: '300000', isDefault: false });
    expect(snapshots?.['min.cleanable.dirty.ratio']).toEqual({ value: '0.1', isDefault: false });
  }, 30_000);
});
