// The single writer. See .claude/rules/architecture.md#why-single-writer and
// .claude/rules/event-sourcing.md#single-writer-lifecycle before touching this —
// the concurrency-auditor agent checks changes here specifically.
//
// Phase 2: partition assignment restores from the latest snapshot (if any) and
// replays events.v1 from snapshot.offset + 1, instead of always from 0. A
// snapshot (seats + idempotency-key LRU) is written every SNAPSHOT_INTERVAL
// commands and on partition revoke -- see snapshot-store.ts.

import { Injectable, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { applyInPlace, decide, type DomainEvent, type MutableSeatMapState } from '@seatlock/domain';
import {
  COMMANDS_TOPIC,
  EVENTS_TOPIC,
  KafkaProducer,
  PartitionedCommandConsumer,
  consumerGroup,
  replayPartitionToEnd,
  unpackEnvelope,
  type Message,
} from '@seatlock/messaging';
import { decodeCommand, decodeEvent, encodeEvent, idempotencyKeyForHoldSeats, keyForEvent } from '@seatlock/seat-map-codec';
import { createLogger, runWithCorrelation } from '@seatlock/logging';
import { IdempotencyCache } from './idempotency-cache.js';
import { newIdempotencyCache, readSnapshot, writeSnapshot } from './snapshot-store.js';

const SNAPSHOT_INTERVAL = 500;
// A periodic snapshot also waits this long since the partition's last one. Every snapshot row carries a whole
// performance (a 60k-seat one is ~3MB), so "every 500 commands" meant one per second at 500 commands/s and
// hundreds of redundant copies on a topic that could not compact them (Phase 9). Replay after a crash is
// cheap (events are small), so a longer snapshot gap costs little. The revoke-time snapshot is never gated.
const SNAPSHOT_MIN_INTERVAL_MS = 30_000;
const IDEMPOTENCY_CACHE_CAPACITY = 10_000;
// Test-only override (saga e2e): a run-scoped events topic so the setup never replays dev history.
const eventsTopic = process.env['SEAT_WRITER_EVENTS_TOPIC'] ?? EVENTS_TOPIC;

@Injectable()
export class WriterService implements OnModuleInit, OnModuleDestroy {
  private readonly nestLog = new Logger(WriterService.name);
  private readonly log = createLogger({ service: 'seat-writer' });
  private readonly brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';

  private readonly partitionState = new Map<number, MutableSeatMapState>();
  private readonly idempotencyCaches = new Map<number, IdempotencyCache>();
  private readonly lastEventOffset = new Map<number, number>();
  private readonly commandsSinceSnapshot = new Map<number, number>();
  private readonly lastSnapshotAtMs = new Map<number, number>();
  /** Performances with a state-changing event since their last written snapshot row, per partition. */
  private readonly dirtyPerformances = new Map<number, Set<string>>();
  private readonly readyPartitions = new Set<number>();
  private readonly producer = new KafkaProducer({
    'bootstrap.servers': this.brokers,
    // Every send is awaited one at a time (commit-after-produce), so librdkafka's default 5ms linger is
    // pure added latency: measured 6.5ms -> 1.23ms per awaited send (Phase 9).
    'linger.ms': 0,
  });
  private consumer?: PartitionedCommandConsumer;

  async onModuleInit(): Promise<void> {
    await this.producer.connect();

    this.consumer = new PartitionedCommandConsumer({
      brokers: this.brokers,
      groupId: consumerGroup('seat-writer', 'commands'),
      topic: COMMANDS_TOPIC,
      restorePartition: (partition) => this.restorePartition(partition),
      onMessage: (message) => this.handleCommand(message),
      onPartitionsRevoked: (partitions) => this.onPartitionsRevoked(partitions),
    });
    await this.consumer.start();
    this.nestLog.log(`started, brokers=${this.brokers}`);
  }

  async onModuleDestroy(): Promise<void> {
    await this.consumer?.stop();
    await this.producer.disconnect();
  }

  status() {
    const seatsLoaded = [...this.partitionState.values()].reduce(
      (sum, state) => sum + Object.keys(state).length,
      0,
    );
    return { readyPartitions: [...this.readyPartitions].sort((a, b) => a - b), seatsLoaded };
  }

  private async restorePartition(partition: number): Promise<void> {
    const snapshot = await readSnapshot(this.brokers, partition);
    // Own copy (snapshot.state may be the shared pristine initial state); folded in place below.
    const state: MutableSeatMapState = { ...snapshot.state };
    let eventsReplayed = 0;
    const fromOffset = snapshot.offset >= 0 ? snapshot.offset + 1 : 0;
    // Keys of commands handled after the last snapshot are not in it (a SIGKILL writes no revoke snapshot).
    // Rebuild them from the replayed outcomes, in the order the live path records them: the wire key IS the
    // holdId (encodeCommand), and every HoldSeats outcome, accepted or rejected, carries it. Without this a
    // redelivered/retried HoldSeats re-ran against state that already holds the seat and was answered
    // SEAT_NOT_AVAILABLE (or recreated an expired hold) -- gap D.
    const idempotencyCache = newIdempotencyCache(IDEMPOTENCY_CACHE_CAPACITY, snapshot.idempotencyKeys);
    const dirty = new Set<string>(); // replayed events are newer than every snapshot row, so their performances need a new row

    await replayPartitionToEnd({
      brokers: this.brokers,
      topic: eventsTopic,
      partition,
      fromOffset,
      onMessage: (message: Message) => {
        if (!message.value) return;
        const envelope = unpackEnvelope(message.value);
        const event = decodeEvent(envelope);
        if (!event) return; // unrecognized type -- forward-compatible, just skip
        // A performance row from an unfinished snapshot is newer than the replay start and already holds
        // every event up to its own offset: applying those again would fold them twice. Its events still
        // count for the idempotency keys and the last event offset below.
        if (message.offset > (snapshot.rowOffsets.get(event.performanceId) ?? -1)) {
          applyInPlace(state, event);
          markDirty(dirty, event);
        }
        if (event.type === 'SeatsHeld' || event.type === 'SeatsHeldRejected') idempotencyCache.record(event.holdId);
        eventsReplayed++;
        this.lastEventOffset.set(partition, message.offset);
      },
    });

    this.partitionState.set(partition, state);
    this.idempotencyCaches.set(partition, idempotencyCache);
    this.commandsSinceSnapshot.set(partition, 0);
    this.lastSnapshotAtMs.set(partition, Date.now());
    this.dirtyPerformances.set(partition, dirty);
    this.readyPartitions.add(partition);
    this.log.info(
      { partition, eventsReplayed, restoredFromSnapshot: snapshot.offset >= 0 },
      'partition restored',
    );
  }

  private async onPartitionsRevoked(partitions: readonly number[]): Promise<void> {
    for (const partition of partitions) {
      await this.snapshotPartition(partition);
      this.readyPartitions.delete(partition);
      this.partitionState.delete(partition);
      this.idempotencyCaches.delete(partition);
      this.lastEventOffset.delete(partition);
      this.commandsSinceSnapshot.delete(partition);
      this.lastSnapshotAtMs.delete(partition);
      this.dirtyPerformances.delete(partition);
    }
  }

  private async snapshotPartition(partition: number): Promise<void> {
    const state = this.partitionState.get(partition);
    const cache = this.idempotencyCaches.get(partition);
    const offset = this.lastEventOffset.get(partition);
    if (state === undefined || cache === undefined || offset === undefined) return; // never processed a command yet
    const dirty = this.dirtyPerformances.get(partition) ?? new Set<string>();
    await writeSnapshot({
      producer: this.producer,
      partition,
      state,
      offset,
      idempotencyKeys: cache.serialize(),
      onlyPerformances: dirty,
    });
    // Cleared only after every row was produced: a failed write exits the process, so no event is ever
    // counted as snapshotted that was not.
    dirty.clear();
    this.lastSnapshotAtMs.set(partition, Date.now());
    this.log.info({ partition, offset }, 'snapshot written');
  }

  private async handleCommand(message: Message): Promise<void> {
    if (!message.value) return;
    const envelope = unpackEnvelope(message.value);
    const command = decodeCommand(envelope);
    if (!command) {
      this.log.warn({ type: envelope.type }, 'unrecognized command type, skipping');
      return;
    }

    const partition = message.partition;
    const idempotencyKey = idempotencyKeyForHoldSeats(envelope);
    const cache = this.idempotencyCaches.get(partition);

    if (idempotencyKey && cache?.has(idempotencyKey)) {
      this.log.info({ commandType: envelope.type, idempotencyKey, partition }, 'duplicate idempotency key, skipping');
      return;
    }

    await runWithCorrelation(
      { correlationId: envelope.correlationId, causationId: envelope.eventId },
      async () => {
        const state = this.partitionState.get(partition) ?? {};
        const events = decide(state, command);

        let lastOffset = this.lastEventOffset.get(partition) ?? -1;
        for (const event of events) {
          const packed = encodeEvent(event, {
            correlationId: envelope.correlationId,
            causationId: envelope.eventId,
          });
          lastOffset = await this.producer.send(eventsTopic, keyForEvent(event), packed, partition);
        }
        this.lastEventOffset.set(partition, lastOffset);

        // Mutate local state only after every event is durably produced. A crash
        // between produce and here leaves state unmutated and the offset
        // uncommitted -- redelivery just reprocesses the same command against
        // the same prior state. See the concurrency-auditor's "offset committed
        // before effect" check.
        for (const event of events) {
          applyInPlace(state, event); // partition state is owned exclusively by this writer
          markDirty(this.dirtyPerformances.get(partition), event);
        }
        this.partitionState.set(partition, state);
        if (idempotencyKey) cache?.record(idempotencyKey);

        this.log.info(
          { commandType: envelope.type, eventTypes: events.map((e) => e.type), partition },
          'command processed',
        );
      },
    );

    const processed = (this.commandsSinceSnapshot.get(partition) ?? 0) + 1;
    this.commandsSinceSnapshot.set(partition, processed);
    // Not reset while time-gated: the snapshot is taken by the first command after the gap has passed.
    if (processed >= SNAPSHOT_INTERVAL && Date.now() - (this.lastSnapshotAtMs.get(partition) ?? 0) >= SNAPSHOT_MIN_INTERVAL_MS) {
      this.commandsSinceSnapshot.set(partition, 0);
      await this.snapshotPartition(partition);
    }
  }
}

/** Rejections carry no state change, so they never make a performance's snapshot row stale. */
function markDirty(dirty: Set<string> | undefined, event: DomainEvent): void {
  if (!dirty || event.type.endsWith('Rejected')) return;
  dirty.add(event.performanceId);
}
