// General-purpose consumer for idempotent projections: one group, one topic,
// serialized message handling with manual commit-after-success. Unlike
// partitioned-command-consumer.ts, there is no restore-before-assign/rebalance
// gate -- projections have no partition-local in-memory state to restore
// before serving, so the default eager rebalance (auto-assign) is fine.
//
// The serialization chain is still required for the same reason
// partitioned-command-consumer.ts needs one: the underlying client's 'data'
// event has no built-in backpressure, so two messages on the same partition
// can start processing concurrently unless chained -- out-of-order writes
// within one partition are a real correctness bug even though every
// projection write here is idempotent (idempotent-but-reordered is still wrong).

import type {
  ConsumerGlobalConfig,
  ConsumerTopicConfig,
  KafkaConsumer as KafkaConsumerType,
  Message,
} from '@confluentinc/kafka-javascript';
import { KafkaConsumer } from './confluent-kafka.js';

export interface EventConsumerOptions {
  readonly brokers: string;
  readonly groupId: string;
  readonly topic: string;
  /** Handle one message. Only throw for an infrastructure failure -- the
   *  offset is not committed and the message will be redelivered. */
  readonly onMessage: (message: Message) => Promise<void>;
}

export class EventConsumer {
  private readonly consumer: KafkaConsumerType;
  private processingChain: Promise<void> = Promise.resolve();

  constructor(private readonly options: EventConsumerOptions) {
    const topicConfig: ConsumerTopicConfig = { 'auto.offset.reset': 'earliest' };
    const globalConfig: ConsumerGlobalConfig = {
      'bootstrap.servers': options.brokers,
      'group.id': options.groupId,
      'enable.auto.commit': false,
      // Default is 45s -- far too slow for a lightweight read-model consumer
      // to be declared dead after a crash. 6s is the broker's own default
      // minimum (group.min.session.timeout.ms); also what makes
      // deleteConsumerGroup's "group not empty" retry window bounded and fast
      // instead of needing to wait out the default.
      'session.timeout.ms': 6_000,
    };
    this.consumer = new KafkaConsumer(globalConfig, topicConfig);
  }

  async start(): Promise<void> {
    await new Promise<void>((resolve, reject) => {
      this.consumer.once('ready', () => resolve());
      this.consumer.once('event.error', reject);
      this.consumer.connect();
    });

    this.consumer.subscribe([this.options.topic]);
    this.consumer.on('data', (message: Message) => {
      this.enqueue(message);
    });
    this.consumer.consume();
  }

  stop(): Promise<void> {
    return new Promise((resolve) => this.consumer.disconnect(() => resolve()));
  }

  private enqueue(message: Message): void {
    this.processingChain = this.processingChain.then(() => this.handle(message));
    this.processingChain.catch((err: unknown) => {
      // Same policy as partitioned-command-consumer.ts: an uncommitted offset
      // here must never let a later message's commit pass it, so crash loudly
      // instead of risking a silently stuck or skipped projection.
      // eslint-disable-next-line no-console
      console.error('[EventConsumer] fatal: message processing failed, stopping', {
        groupId: this.options.groupId,
        err,
      });
      process.exit(1);
    });
  }

  private async handle(message: Message): Promise<void> {
    await this.options.onMessage(message);
    this.consumer.commitMessage(message);
  }
}
