// Minimal topic admin for tests that need a dedicated, throwaway topic (see
// consumer-lag.integration.spec.ts and apps/projector/test for prior art that
// previously duplicated this inline). ensure-topics.ts stays as the
// production-topic bootstrap; this is the general-purpose primitive it and
// ad-hoc test topics both need.

import type { NewTopic } from '@confluentinc/kafka-javascript';
import { AdminClient, CODES } from './confluent-kafka.js';

export function createTopic(brokers: string, topic: string, partitions = 1): Promise<void> {
  const spec: NewTopic = { topic, num_partitions: partitions, replication_factor: 1 };
  const admin = AdminClient.create({ 'bootstrap.servers': brokers });
  return new Promise((resolve, reject) => {
    admin.createTopic(spec, (err) => {
      admin.disconnect();
      if (!err || err.code === CODES.ERRORS.ERR_TOPIC_ALREADY_EXISTS) resolve();
      else reject(err);
    });
  });
}

export function deleteTopic(brokers: string, topic: string): Promise<void> {
  const admin = AdminClient.create({ 'bootstrap.servers': brokers });
  return new Promise((resolve) => {
    admin.deleteTopic(topic, () => {
      admin.disconnect();
      resolve();
    });
  });
}
