// Explicit topic creation. Producers run with allowAutoTopicCreation: false
// (implicit topic creation hides partition-count/config mistakes) so this must
// run once before anything produces. See .claude/rules/messaging.md#topic-naming
// — commands/events/snapshots partition counts must match.

import type { NewTopic } from '@confluentinc/kafka-javascript';
import { AdminClient, CODES } from './confluent-kafka.js';
import { COMMANDS_TOPIC, EVENTS_TOPIC, SNAPSHOTS_TOPIC, DEV_PARTITION_COUNT } from './topics.js';

export interface EnsureTopicsOptions {
  readonly brokers: string;
  readonly partitions?: number;
}

export async function ensureTopics(options: EnsureTopicsOptions): Promise<void> {
  const partitions = options.partitions ?? DEV_PARTITION_COUNT;
  const admin = AdminClient.create({ 'bootstrap.servers': options.brokers });

  const topics: NewTopic[] = [
    { topic: COMMANDS_TOPIC, num_partitions: partitions, replication_factor: 1 },
    { topic: EVENTS_TOPIC, num_partitions: partitions, replication_factor: 1 },
    {
      topic: SNAPSHOTS_TOPIC,
      num_partitions: partitions,
      replication_factor: 1,
      config: { 'cleanup.policy': 'compact' },
    },
  ];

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
