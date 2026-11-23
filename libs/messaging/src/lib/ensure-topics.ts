// Explicit topic creation. Producers run with allowAutoTopicCreation: false
// (implicit topic creation hides partition-count/config mistakes) so this must
// run once before anything produces. See .claude/rules/messaging.md#topic-naming
// — commands/events/snapshots partition counts must match, and retention is
// explicit per topic: the broker default (7d) silently deleted the events log
// once, which breaks "Kafka is the only source of truth".
//
// Create-only: an ALREADY-EXISTING topic keeps whatever config it has.
// @confluentinc/kafka-javascript 1.10 exposes no alterConfigs /
// incrementalAlterConfigs / describeConfigs, so this cannot correct or even
// detect a stale config — see messaging.md's gotchas for the manual fix.

import type { NewTopic } from '@confluentinc/kafka-javascript';
import { AdminClient, CODES } from './confluent-kafka.js';
import { COMMANDS_TOPIC, EVENTS_TOPIC, SNAPSHOTS_TOPIC, SAGA_TOPIC, SAGA_COMMANDS_TOPIC, WAITING_ROOM_TOPIC, WAITING_ROOM_COMMANDS_TOPIC, SCANS_TOPIC, DEV_PARTITION_COUNT } from './topics.js';

const SEVEN_DAYS_MS = String(7 * 24 * 60 * 60 * 1000);

export interface EnsureTopicsOptions {
  readonly brokers: string;
  readonly partitions?: number;
}

/** The production topic table (messaging.md#topic-naming) as createTopic specs. */
export function topicSpecs(partitions: number): NewTopic[] {
  return [
    { topic: COMMANDS_TOPIC, num_partitions: partitions, replication_factor: 1, config: { 'retention.ms': SEVEN_DAYS_MS } },
    // Infinite: the events log is the source of truth (architecture.md invariant 1).
    { topic: EVENTS_TOPIC, num_partitions: partitions, replication_factor: 1, config: { 'retention.ms': '-1' } },
    { topic: SNAPSHOTS_TOPIC, num_partitions: partitions, replication_factor: 1, config: { 'cleanup.policy': 'compact' } },
    { topic: SAGA_TOPIC, num_partitions: partitions, replication_factor: 1, config: { 'retention.ms': '-1' } },
    { topic: SAGA_COMMANDS_TOPIC, num_partitions: partitions, replication_factor: 1, config: { 'retention.ms': SEVEN_DAYS_MS } },
    { topic: WAITING_ROOM_COMMANDS_TOPIC, num_partitions: partitions, replication_factor: 1, config: { 'retention.ms': SEVEN_DAYS_MS } },
    { topic: WAITING_ROOM_TOPIC, num_partitions: partitions, replication_factor: 1, config: { 'retention.ms': '-1' } },
    { topic: SCANS_TOPIC, num_partitions: partitions, replication_factor: 1, config: { 'retention.ms': '-1' } },
  ];
}

/** Creates each topic; an already-existing one is left untouched (see header). */
export async function createTopics(brokers: string, topics: readonly NewTopic[]): Promise<void> {
  const admin = AdminClient.create({ 'bootstrap.servers': brokers });
  try {
    for (const topic of topics) {
      await new Promise<void>((resolve, reject) => {
        admin.createTopic(topic, (err) => {
          if (!err || err.code === CODES.ERRORS.ERR_TOPIC_ALREADY_EXISTS) {
            resolve();
          } else {
            reject(err);
          }
        });
      });
    }
  } finally {
    admin.disconnect();
  }
}

export function ensureTopics(options: EnsureTopicsOptions): Promise<void> {
  return createTopics(options.brokers, topicSpecs(options.partitions ?? DEV_PARTITION_COUNT));
}
