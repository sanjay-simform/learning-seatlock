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
// Revoke is symmetric: `onPartitionsRevoked` is awaited before `unassign()`, so
// a snapshot write started on revoke completes before the partition is released (Phase 2).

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
  readonly onPartitionsRevoked?: (partitions: readonly number[]) => void | Promise<void>;
}

export class PartitionedCommandConsumer {
  private readonly consumer: KafkaConsumerType;
  // Serializes handle() calls across ALL assigned partitions. 'data' fires
  // per message with no back-pressure on the previous listener call, so
  // without this chain two messages on the same partition can run handle()
  // concurrently -- silently breaking the single-writer's one invariant
  // (see architecture.md#why-single-writer). A real bug caught by running
  // this for real: two competing HoldSeats for the same seat both succeeded.
  private processingChain: Promise<void> = Promise.resolve();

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
      this.enqueue(message);
    });
    this.consumer.consume();
  }

  stop(): Promise<void> {
    return new Promise((resolve) => this.consumer.disconnect(() => resolve()));
  }

  /** Chains onto the running tail instead of firing independently -- this IS
   *  the serialization the single-writer depends on. Partitions are handled
   *  on one shared chain (fine for Phase 1's partition count); splitting the
   *  chain per-partition is the natural optimization if that ever throttles
   *  throughput, but never remove the chaining itself. */
  private enqueue(message: Message): void {
    this.processingChain = this.processingChain.then(() => this.handle(message));
    this.processingChain.catch((err: unknown) => {
      // An uncommitted offset here must never let a later message's commit
      // pass it -- that would skip it forever on the next restart. Crash
      // loudly instead of risking silent data loss (see conventions.md).
      // eslint-disable-next-line no-console
      console.error('[PartitionedCommandConsumer] fatal: command processing failed, stopping', err);
      process.exit(1);
    });
  }

  private async handle(message: Message): Promise<void> {
    await this.options.onMessage(message);
    this.consumer.commitMessage(message);
  }

  private onRebalance(err: LibrdKafkaError, assignments: Assignment[]): void {
    if (err.code === CODES.ERRORS.ERR__ASSIGN_PARTITIONS) {
      void this.assignAfterRestore(assignments);
    } else if (err.code === CODES.ERRORS.ERR__REVOKE_PARTITIONS) {
      void this.revoke(assignments);
    }
  }

  private async revoke(assignments: Assignment[]): Promise<void> {
    await this.options.onPartitionsRevoked?.(assignments.map((a) => a.partition));
    this.consumer.unassign();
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
