// The single-writer's consumer: manual partition assignment via rebalance_cb, so
// no command is processed for a partition until it has been restored. See
// .claude/rules/architecture.md#why-single-writer and
// .claude/rules/event-sourcing.md#single-writer-lifecycle.
//
// Only handles the EAGER (default) rebalance protocol — correct for the single
// seat-writer instance Phase 1 runs. Scaling to multiple instances later needs
// cooperative-sticky handling (incrementalAssign/incrementalUnassign); that is
// out of scope until a phase actually runs more than one writer.
//
// Passing rebalance_cb as a FUNCTION (not `true`) disables librdkafka's automatic
// assign() on rebalance — the caller decides when to accept the assignment. That
// pause is the entire mechanism: restorePartition() runs for every partition in
// the batch before assign() is called, so commands are physically undeliverable
// until state is ready. Committing only after onMessage succeeds is what keeps
// "offset committed before effect" from happening — see the concurrency-auditor.

import type {
  Assignment,
  ConsumerGlobalConfig,
  ConsumerTopicConfig,
  KafkaConsumer as KafkaConsumerType,
  LibrdKafkaError,
  Message,
} from '@confluentinc/kafka-javascript';
import { CODES, KafkaConsumer } from './confluent-kafka.js';

export interface PartitionedCommandConsumerOptions {
  readonly brokers: string;
  readonly groupId: string;
  readonly topic: string;
  /** Runs once per newly-assigned partition, before the assignment takes effect.
   *  Typically rebuilds in-memory state by replaying the events topic. */
  readonly restorePartition: (partition: number) => Promise<void>;
  /** Handle one command. Only throw for an infrastructure failure — the offset
   *  is not committed and the message will be redelivered. A business rejection
   *  is a normal decide() outcome, not a throw. */
  readonly onMessage: (message: Message) => Promise<void>;
  readonly onPartitionsRevoked?: (partitions: readonly number[]) => void;
}

export class PartitionedCommandConsumer {
  private readonly consumer: KafkaConsumerType;

  constructor(private readonly options: PartitionedCommandConsumerOptions) {
    const topicConfig: ConsumerTopicConfig = { 'auto.offset.reset': 'earliest' };
    const globalConfig: ConsumerGlobalConfig = {
      'bootstrap.servers': options.brokers,
      'group.id': options.groupId,
      'enable.auto.commit': false,
      rebalance_cb: (err: LibrdKafkaError, assignments: Assignment[]) =>
        this.onRebalance(err, assignments),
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
      void this.handle(message);
    });
    this.consumer.consume();
  }

  stop(): Promise<void> {
    return new Promise((resolve) => this.consumer.disconnect(() => resolve()));
  }

  private async handle(message: Message): Promise<void> {
    await this.options.onMessage(message);
    this.consumer.commitMessage(message);
  }

  private onRebalance(err: LibrdKafkaError, assignments: Assignment[]): void {
    if (err.code === CODES.ERRORS.ERR__ASSIGN_PARTITIONS) {
      void this.assignAfterRestore(assignments);
    } else if (err.code === CODES.ERRORS.ERR__REVOKE_PARTITIONS) {
      this.consumer.unassign();
      this.options.onPartitionsRevoked?.(assignments.map((a) => a.partition));
    }
  }

  private async assignAfterRestore(assignments: Assignment[]): Promise<void> {
    // Sequential on purpose: keeps restore load predictable and the logs readable.
    // Parallelizing is safe (each partition's state is independent) if startup
    // time on many partitions ever becomes the bottleneck.
    for (const assignment of assignments) {
      await this.options.restorePartition(assignment.partition);
    }
    this.consumer.assign(assignments);
  }
}
