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

const BATCH_SIZE = 500;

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
        pump();
      });
    });

    // Batch consume, one call at a time -- not flowing mode ('data' + consume()).
    // In flowing mode, disconnecting from a 'data' handler while a producer keeps
    // appending to the partition, disconnect() did not call back (reproduced by
    // the "keeps appending" case in replay-partition.integration.spec.ts). Here
    // disconnect() only ever runs from a batch callback, with no fetch in flight,
    // and nothing at or past targetOffset is delivered.
    // Never ask for more than remains below targetOffset: consume(n) waits up to
    // the consume timeout PER MESSAGE until it has n, so on a partition that is
    // still being appended to an oversized batch keeps filling with messages
    // past the target (measured: a constant ~3.3s per call instead of ~1s).
    // Offsets can have gaps (compaction, transaction markers); then the batch
    // just ends on the consume timeout and anything past the target is dropped.
    let nextOffset = fromOffset;
    const pump = () => {
      consumer.consume(Math.min(BATCH_SIZE, targetOffset - nextOffset), (err, messages) => {
        if (err) {
          consumer.disconnect(() => reject(err));
          return;
        }
        for (const message of messages) {
          if (message.offset >= targetOffset) break;
          deliver(message);
        }
        const last = messages.at(-1);
        if (last) nextOffset = last.offset + 1;
        if (nextOffset >= targetOffset) finish();
        else pump(); // empty batch = consume timeout with nothing fetched yet; poll again
      });
    };

    const deliver = (message: Message) => {
      try {
        onMessage(message);
      } catch (err) {
        // A malformed/undecodable message must not crash-loop the writer on restart.
        // Log and continue; single bad messages must never block replay of everything after.
        console.error('Error processing message at offset', message.offset, ':', err);
      }
    };

    consumer.on('event.error', (err) => reject(err));

    consumer.connect();
  });
}
