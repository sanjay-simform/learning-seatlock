// Read-only lag introspection for a Kafka consumer group: per-partition
// high-watermark offset minus committed offset, plus a total. Backs `./x lag`
// (see .claude/rules/infra.md -- the debugging surface is ./x scripts, not an
// observability stack). Uses the same AdminClient the project already uses
// for topic creation (ensure-topics.ts) -- no new client type introduced.

import type { GroupResults, ListOffsetsResult, TopicDescription } from '@confluentinc/kafka-javascript';
import { AdminClient, OffsetSpec } from './confluent-kafka.js';

export interface ConsumerLagOptions {
  readonly brokers: string;
  readonly groupId: string;
  readonly topic: string;
}

export interface PartitionLag {
  readonly partition: number;
  readonly highWaterMarkOffset: number;
  readonly committedOffset: number;
  readonly lag: number;
}

export interface ConsumerLag {
  readonly partitions: readonly PartitionLag[];
  readonly total: number;
}

export async function getConsumerLag(options: ConsumerLagOptions): Promise<ConsumerLag> {
  const { brokers, groupId, topic } = options;
  const admin = AdminClient.create({ 'bootstrap.servers': brokers });

  try {
    const partitionNumbers = await describeTopicPartitions(admin, topic);

    const [highWaterMarks, committedOffsets] = await Promise.all([
      listLatestOffsets(admin, topic, partitionNumbers),
      listCommittedOffsets(admin, groupId, topic, partitionNumbers),
    ]);

    const partitions: PartitionLag[] = partitionNumbers.map((partition) => {
      const highWaterMarkOffset = highWaterMarks.get(partition) ?? 0;
      const committedOffset = Math.max(0, committedOffsets.get(partition) ?? 0);
      const lag = Math.max(0, highWaterMarkOffset - committedOffset);
      return { partition, highWaterMarkOffset, committedOffset, lag };
    });

    return { partitions, total: partitions.reduce((sum, p) => sum + p.lag, 0) };
  } finally {
    admin.disconnect();
  }
}

function describeTopicPartitions(
  admin: ReturnType<typeof AdminClient.create>,
  topic: string,
): Promise<number[]> {
  return new Promise((resolve, reject) => {
    admin.describeTopics([topic], {}, (err, result: TopicDescription[]) => {
      if (err) {
        reject(err);
        return;
      }
      const description = result[0];
      if (!description || description.error) {
        reject(description?.error ?? new Error(`topic not found: ${topic}`));
        return;
      }
      resolve(description.partitions.map((p) => p.partition));
    });
  });
}

function listLatestOffsets(
  admin: ReturnType<typeof AdminClient.create>,
  topic: string,
  partitions: number[],
): Promise<Map<number, number>> {
  return new Promise((resolve, reject) => {
    admin.listOffsets(
      partitions.map((partition) => ({ topic, partition, offset: OffsetSpec.LATEST })),
      {},
      (err, result: ListOffsetsResult[]) => {
        if (err) {
          reject(err);
          return;
        }
        resolve(new Map(result.map((r) => [r.partition, r.offset])));
      },
    );
  });
}

function listCommittedOffsets(
  admin: ReturnType<typeof AdminClient.create>,
  groupId: string,
  topic: string,
  partitions: number[],
): Promise<Map<number, number>> {
  return new Promise((resolve, reject) => {
    admin.listConsumerGroupOffsets(
      [{ groupId, partitions: partitions.map((partition) => ({ topic, partition })) }],
      {},
      (err, result: GroupResults[]) => {
        if (err) {
          reject(err);
          return;
        }
        const group = result[0];
        if (group?.error) {
          reject(group.error);
          return;
        }
        // A partition the group has never committed comes back with a
        // negative sentinel offset (verified empirically: -1001, not a
        // documented constant) -- not an error, just "fully behind".
        // Confirmed a never-existing group returns no error at all, only
        // sentinel offsets, so no error is swallowed here.
        resolve(new Map((group?.partitions ?? []).filter((p) => p.offset >= 0).map((p) => [p.partition, p.offset])));
      },
    );
  });
}
