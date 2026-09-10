// The single writer. See .claude/rules/architecture.md#why-single-writer and
// .claude/rules/event-sourcing.md#single-writer-lifecycle before touching this —
// the concurrency-auditor agent checks changes here specifically.
//
// Phase 1: no snapshots. Every partition assignment fully replays events.v1 for
// that partition from offset 0. Phase 2 adds a compacted snapshot topic to
// shorten this; feeling the replay cost here is the point of doing it this way
// first.

import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import type { Message } from '@confluentinc/kafka-javascript';
import { apply, decide, initialSeatMapState, type SeatMapState } from '@seatlock/domain';
import {
  COMMANDS_TOPIC,
  EVENTS_TOPIC,
  KafkaProducer,
  PartitionedCommandConsumer,
  consumerGroup,
  replayPartitionToEnd,
  unpackEnvelope,
} from '@seatlock/messaging';
import { decodeCommand, decodeEvent, encodeEvent, keyForEvent } from '@seatlock/seat-map-codec';
import { createLogger, runWithCorrelation } from '@seatlock/logging';

@Injectable()
export class WriterService implements OnModuleInit, OnModuleDestroy {
  private readonly nestLog = new Logger(WriterService.name);
  private readonly log = createLogger({ service: 'seat-writer' });
  private readonly brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';

  private readonly partitionState = new Map<number, SeatMapState>();
  private readonly readyPartitions = new Set<number>();
  private readonly producer = new KafkaProducer({ 'bootstrap.servers': this.brokers });
  private consumer?: PartitionedCommandConsumer;

  async onModuleInit(): Promise<void> {
    await this.producer.connect();

    this.consumer = new PartitionedCommandConsumer({
      brokers: this.brokers,
      groupId: consumerGroup('seat-writer', 'commands'),
      topic: COMMANDS_TOPIC,
      restorePartition: (partition) => this.restorePartition(partition),
      onMessage: (message) => this.handleCommand(message),
      onPartitionsRevoked: (partitions) => {
        for (const partition of partitions) {
          this.readyPartitions.delete(partition);
          this.partitionState.delete(partition);
        }
      },
    });
    await this.consumer.start();
    this.nestLog.log(`started, brokers=${this.brokers}`);
  }

  async onModuleDestroy(): Promise<void> {
    await this.consumer?.stop();
    await this.producer.disconnect();
  }

  status() {
    return {
      readyPartitions: [...this.readyPartitions].sort((a, b) => a - b),
      performancesLoaded: [...this.partitionState.values()].reduce(
        (sum, state) => sum + new Set(Object.values(state).map((s) => s.status)).size,
        0,
      ),
    };
  }

  private async restorePartition(partition: number): Promise<void> {
    let state = initialSeatMapState;
    let eventsReplayed = 0;

    await replayPartitionToEnd({
      brokers: this.brokers,
      topic: EVENTS_TOPIC,
      partition,
      fromOffset: 0,
      onMessage: (message: Message) => {
        if (!message.value) return;
        const envelope = unpackEnvelope(message.value);
        const event = decodeEvent(envelope);
        if (!event) return; // unrecognized type -- forward-compatible, just skip
        state = apply(state, event);
        eventsReplayed++;
      },
    });

    this.partitionState.set(partition, state);
    this.readyPartitions.add(partition);
    this.log.info({ partition, eventsReplayed }, 'partition restored');
  }

  private async handleCommand(message: Message): Promise<void> {
    if (!message.value) return;
    const envelope = unpackEnvelope(message.value);
    const command = decodeCommand(envelope);
    if (!command) {
      this.log.warn({ type: envelope.type }, 'unrecognized command type, skipping');
      return;
    }

    await runWithCorrelation(
      { correlationId: envelope.correlationId, causationId: envelope.eventId },
      async () => {
        const partition = message.partition;
        const state = this.partitionState.get(partition) ?? initialSeatMapState;
        const events = decide(state, command);

        for (const event of events) {
          const packed = encodeEvent(event, {
            correlationId: envelope.correlationId,
            causationId: envelope.eventId,
          });
          await this.producer.send(EVENTS_TOPIC, keyForEvent(event), packed, partition);
        }

        // Mutate local state only after every event is durably produced. A crash
        // between produce and here leaves state unmutated and the offset
        // uncommitted -- redelivery just reprocesses the same command against
        // the same prior state. See the concurrency-auditor's "offset committed
        // before effect" check.
        this.partitionState.set(partition, events.reduce(apply, state));

        this.log.info(
          { commandType: envelope.type, eventTypes: events.map((e) => e.type), partition },
          'command processed',
        );
      },
    );
  }
}
