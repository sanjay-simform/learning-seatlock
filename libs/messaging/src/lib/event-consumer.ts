// General-purpose consumer for idempotent projections: one group, one topic,
// serialized message handling with manual commit-after-success. Unlike
// partitioned-command-consumer.ts, there is no restore-before-assign/rebalance
// gate -- projections have no partition-local in-memory state to restore
// before serving, so the default eager rebalance (auto-assign) is fine.
//
// Batch consume, ONE batch in flight and handled strictly in order before the next fetch (the same shape
// as partitioned-command-consumer.ts). The first version used flowing mode ('data' + an unbounded promise
// chain): nothing limited how many messages were buffered, so a projector with a ~450k-event backlog held
// the whole backlog in memory (3.7GB RSS within ~40s) and died with "JavaScript heap out of memory" (Phase 9).
// In-order, one-at-a-time handling is also what keeps writes within a partition from being reordered even
// though every projection write is idempotent (idempotent-but-reordered is still wrong).
// Offset commits are coalesced (offset-committer.ts).

import type {
  ConsumerGlobalConfig,
  ConsumerTopicConfig,
  KafkaConsumer as KafkaConsumerType,
  Message,
} from '@confluentinc/kafka-javascript';
import { KafkaConsumer } from './confluent-kafka.js';
import { OffsetCommitter } from './offset-committer.js';

const BATCH_SIZE = 100;
// Bounds how long an idle topic keeps a consume() in flight (and how long stop() waits for it).
const CONSUME_TIMEOUT_MS = 100;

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
  private readonly committer: OffsetCommitter;
  private pumping: Promise<void> = Promise.resolve();
  private stopping = false;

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
    this.committer = new OffsetCommitter(this.consumer, 'EventConsumer');
  }

  async start(): Promise<void> {
    await new Promise<void>((resolve, reject) => {
      this.consumer.once('ready', () => resolve());
      this.consumer.once('event.error', reject);
      this.consumer.connect();
    });

    this.consumer.subscribe([this.options.topic]);
    this.consumer.setDefaultConsumeTimeout(CONSUME_TIMEOUT_MS);
    this.pumping = this.pump();
    this.pumping.catch((err: unknown) => {
      // An unhandled message must never let a later message's commit pass it (it would be skipped forever
      // on the next restart), and a failed consume leaves the projection silently stuck: crash loudly.
      // eslint-disable-next-line no-console
      console.error('[EventConsumer] fatal: message processing failed, stopping', {
        groupId: this.options.groupId,
        err,
      });
      process.exit(1);
    });
  }

  /** Finishes the in-flight batch (no consume() is in flight at disconnect), commits what was handled, leaves the group. */
  async stop(): Promise<void> {
    this.stopping = true;
    await this.pumping.catch(() => undefined);
    this.committer.flush(true);
    await new Promise<void>((resolve) => this.consumer.disconnect(() => resolve()));
  }

  private async pump(): Promise<void> {
    while (!this.stopping) {
      const messages = await new Promise<Message[]>((resolve, reject) =>
        this.consumer.consume(BATCH_SIZE, (err, batch) => (err ? reject(err) : resolve(batch))),
      );
      for (const message of messages) {
        if (this.stopping) return; // unhandled messages stay uncommitted -> redelivered
        await this.options.onMessage(message);
        this.committer.mark(message);
      }
    }
  }
}
