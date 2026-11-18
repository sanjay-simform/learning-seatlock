// Catch-up read: consume one topic partition from `fromOffset` to whatever its
// high-water mark was at the moment this call started, then stop. This is the
// Phase-1 restore mechanism for seat-writer (full replay every restart — see
// .claude/rules/event-sourcing.md#single-writer-lifecycle; Phase 2 adds
// snapshots specifically to shorten this).
//
// Uses a manually-assigned KafkaConsumer (no consumer-group coordination) so it
// never competes with the writer's own group for partitions.

import type { ConsumerGlobalConfig, Message } from '@confluentinc/kafka-javascript';
import { randomUUID } from 'node:crypto';
import { KafkaConsumer } from './confluent-kafka.js';

export interface ReplayPartitionOptions {
  readonly brokers: string;
  readonly topic: string;
  readonly partition: number;
  readonly fromOffset: number;
  readonly onMessage: (message: Message) => void;
}

export function replayPartitionToEnd(options: ReplayPartitionOptions): Promise<void> {
  const { brokers, topic, partition, fromOffset, onMessage } = options;

  const consumer = new KafkaConsumer(
    {
      'bootstrap.servers': brokers,
      'group.id': `seatlock.replay.${randomUUID()}`, // never joins a real group
      'enable.auto.commit': false,
    } satisfies ConsumerGlobalConfig,
    {},
  );

  return new Promise((resolve, reject) => {
    let targetOffset = -1; // exclusive upper bound; set once the watermark is known

    const finish = () => {
      consumer.disconnect(() => resolve());
    };

    consumer.on('ready', () => {
      consumer.queryWatermarkOffsets(topic, partition, 10_000, (err, offsets) => {
        if (err) {
          consumer.disconnect();
          reject(err);
          return;
        }

        targetOffset = offsets.highOffset;
        if (fromOffset >= targetOffset) {
          finish();
          return;
        }

        // Records below log start are gone (delete-retention or DeleteRecords).
        // Without this, librdkafka's offset reset (no auto.offset.reset => END)
        // jumps past targetOffset and this promise never settles. Never fall back
        // to earliest: rebuilding writer state from a partial log allows oversell.
        // Compaction does not advance log start, so compacted topics read from 0 are fine.
        if (fromOffset < offsets.lowOffset) {
          const err = new Error(
            `${topic} partition ${partition}: fromOffset ${fromOffset} < log-start offset ${offsets.lowOffset} -- ` +
              'events were deleted by retention; refusing to restore from a truncated log',
          );
          consumer.disconnect(() => reject(err));
          return;
        }

        consumer.assign([{ topic, partition, offset: fromOffset }]);
        consumer.consume();
      });
    });

    consumer.on('data', (message) => {
      try {
        onMessage(message);
      } catch (err) {
        // A malformed/undecodable message must not crash-loop the writer on restart.
        // Log and continue; single bad messages must never block replay of everything after.
        console.error('Error processing message at offset', message.offset, ':', err);
      }
      if (targetOffset >= 0 && message.offset + 1 >= targetOffset) {
        finish();
      }
    });

    consumer.on('event.error', (err) => reject(err));

    consumer.connect();
  });
}
