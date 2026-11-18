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
//
// Multi-topic (`topics`, Phase 5 workflow): ownership is per partition NUMBER. The
// range assignor gives partition p of every subscribed topic with the same
// partition count to the same member, and under EAGER rebalancing each assign /
// revoke callback carries the member's whole assignment across all topics in one
// batch -- so restorePartition(p) runs once per number before any topic's p is
// assigned, and onPartitionsRevoked gets each number once. Proven by
// partitioned-command-consumer.integration.spec.ts (two topics, two members).

import type {
  Assignment,
  ConsumerGlobalConfig,
  ConsumerTopicConfig,
  KafkaConsumer as KafkaConsumerType,
  LibrdKafkaError,
  Message,
} from '@confluentinc/kafka-javascript';
import { CODES, KafkaConsumer } from './confluent-kafka.js';

const BATCH_SIZE = 100;
// Bounds both the latency of a quiet topic (a batch returns on timeout) and how
// long stop() waits for the in-flight consume() to come back.
const CONSUME_TIMEOUT_MS = 100;

export interface PartitionedCommandConsumerOptions {
  readonly brokers: string;
  readonly groupId: string;
  /** Exactly one of `topic` / `topics`. Every topic in `topics` must have the
   *  same partition count, or partition p's topics are not co-assigned. */
  readonly topic?: string;
  readonly topics?: readonly string[];
  /** Runs once per newly-assigned partition NUMBER (across all topics), before the assignment takes effect.
   *  Typically rebuilds in-memory state by replaying the events topic. */
  readonly restorePartition: (partition: number) => Promise<void>;
  /** Handle one command (`message.topic` says which topic). Only throw for an infrastructure failure — the offset
   *  is not committed and the message will be redelivered. A business rejection
   *  is a normal decide() outcome, not a throw. */
  readonly onMessage: (message: Message) => Promise<void>;
  /** Each revoked partition NUMBER once, however many topics it spans. */
  readonly onPartitionsRevoked?: (partitions: readonly number[]) => void | Promise<void>;
}

function partitionNumbers(assignments: readonly Assignment[]): number[] {
  return [...new Set(assignments.map((a) => a.partition))];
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
  private revoking: Promise<void> = Promise.resolve();
  private stopping = false;
  private pumping: Promise<void> = Promise.resolve();
  private readonly topics: string[];

  constructor(private readonly options: PartitionedCommandConsumerOptions) {
    const { topic, topics } = options;
    if ((topic === undefined) === (topics === undefined) || (topics !== undefined && topics.length === 0)) {
      throw new Error('PartitionedCommandConsumer: pass exactly one of `topic` or a non-empty `topics`');
    }
    this.topics = topic !== undefined ? [topic] : [...new Set(topics)];
    const topicConfig: ConsumerTopicConfig = { 'auto.offset.reset': 'earliest' };
    const globalConfig: ConsumerGlobalConfig = {
      'bootstrap.servers': options.brokers,
      'group.id': options.groupId,
      'enable.auto.commit': false,
      // librdkafka's default is 45s: a crashed (SIGKILLed) writer's member then
      // holds every partition that long before a restarted writer is assigned
      // anything -- the whole time no command is processed. 6s is the broker's
      // own minimum (group.min.session.timeout.ms), same as event-consumer.ts.
      // A slow restorePartition() cannot trip it: heartbeats come from
      // librdkafka's internal thread, the native rebalance_cb only queues the
      // event to JS and returns, and max.poll.interval.ms (default 300s) is
      // satisfied by the native consume-loop thread, which keeps polling while
      // JS restores (assign() is deferred, so those polls simply return
      // nothing). Proven by partitioned-command-consumer.integration.spec.ts (a
      // restore 2.5x longer than the session, no revoke, assigned once).
      'session.timeout.ms': 6_000,
      // Kafka's guidance: at most 1/3 of the session timeout (default 3s is 1/2).
      'heartbeat.interval.ms': 2_000,
      // Explicit, not librdkafka's 'range,roundrobin' default: range is what
      // co-assigns partition p of every topic to one member, and an eager
      // strategy is what the one-batch assign/revoke handling below assumes.
      'partition.assignment.strategy': 'range',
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

    this.consumer.subscribe(this.topics);
    this.consumer.setDefaultConsumeTimeout(CONSUME_TIMEOUT_MS);
    this.pumping = this.pump();
    this.pumping.catch((err: unknown) => {
      // eslint-disable-next-line no-console
      console.error('[PartitionedCommandConsumer] fatal: consume failed', err);
      process.exit(1);
    });
  }

  /** Batch consume, one call in flight -- NOT flowing mode ('data' + consume()).
   *  Disconnecting a flowing consumer while its partition keeps receiving appends
   *  hung (replay-partition.ts) or killed the process natively (stop() under live
   *  appends). Here stop() sets `stopping`, awaits the last consume callback, and
   *  only then disconnects, so no fetch is ever in flight at close. */
  private async pump(): Promise<void> {
    while (!this.stopping) {
      const messages = await new Promise<Message[]>((resolve, reject) =>
        this.consumer.consume(BATCH_SIZE, (err, batch) => (err ? reject(err) : resolve(batch))),
      );
      for (const message of messages) this.enqueue(message);
    }
  }

  /** Graceful leave: finish the in-flight command, then disconnect. librdkafka's
   *  close() delivers the revoke rebalance and blocks until the app unassigns,
   *  so disconnect() completes only after revoke() (onPartitionsRevoked ->
   *  revoke-time snapshot -> unassign) has run; close then sends LeaveGroup, so a
   *  restarted writer is assigned at once instead of after the session timeout. */
  async stop(): Promise<void> {
    this.stopping = true; // later deliveries stay uncommitted -> redelivered to the next owner
    await this.pumping; // last consume() returned: nothing in flight at disconnect
    await this.processingChain;
    await new Promise<void>((resolve) => this.consumer.disconnect(() => resolve()));
    await this.revoking;
  }

  /** Chains onto the running tail instead of firing independently -- this IS
   *  the serialization the single-writer depends on. Partitions are handled
   *  on one shared chain (fine for Phase 1's partition count); splitting the
   *  chain per-partition is the natural optimization if that ever throttles
   *  throughput, but never remove the chaining itself. */
  private enqueue(message: Message): void {
    if (this.stopping) return;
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
      if (this.stopping) return; // assign() during/after close would throw
      void this.assignAfterRestore(assignments);
    } else if (err.code === CODES.ERRORS.ERR__REVOKE_PARTITIONS) {
      this.revoking = this.revoke(assignments);
      this.revoking.catch((revokeErr: unknown) => {
        // A failed revoke (e.g. snapshot write) must not leave the partition
        // half-released -- same crash-loudly policy as enqueue().
        // eslint-disable-next-line no-console
        console.error('[PartitionedCommandConsumer] fatal: partition revoke failed', revokeErr);
        process.exit(1);
      });
    }
  }

  private async revoke(assignments: Assignment[]): Promise<void> {
    await this.options.onPartitionsRevoked?.(partitionNumbers(assignments));
    this.consumer.unassign();
  }

  private async assignAfterRestore(assignments: Assignment[]): Promise<void> {
    // Sequential on purpose: keeps restore load predictable and the logs readable.
    // Parallelizing is safe (each partition's state is independent) if startup
    // time on many partitions ever becomes the bottleneck.
    // Per partition NUMBER: with several topics, p appears once per topic here,
    // and every topic's p stays unassigned (undeliverable) until all restores finish.
    for (const partition of partitionNumbers(assignments)) {
      await this.options.restorePartition(partition);
    }
    if (this.stopping) return; // stop() raced the restore: nothing to serve, assign() after close throws
    this.consumer.assign(assignments);
  }
}
