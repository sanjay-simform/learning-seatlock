// Proves Phase 4's hold-expiry loop end to end against live Compose infra
// (Kafka + RabbitMQ), with the real seat-writer and workflow binaries:
//   1. a TTL hold is freed by a RabbitMQ-delayed timer -> ExpireHold -> HoldExpired;
//   2. a stale ExpireHold for an already-expired hold is rejected (HOLD_NOT_FOUND)
//      and never frees a later holder;
//   3. the timer survives a SIGKILL of workflow mid-wait (it lives in RabbitMQ,
//      not in workflow's memory) -- and is not merely re-armed from Kafka on restart.
// Isolation: RUN_ID-prefixed performanceIds/holdIds, RabbitMQ topology prefix
// and workflow consumer group. Only workflow is killed mid-test: a SIGKILLed
// seat-writer would stall its shared group for session.timeout.ms (6s).

import type { ChildProcess } from 'node:child_process';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Command, DomainEvent } from '@seatlock/domain';
import {
  COMMANDS_TOPIC,
  DEV_PARTITION_COUNT,
  EventConsumer,
  KafkaProducer,
  WorkQueue,
  consumerGroup,
  createTopic,
  deleteConsumerGroup,
  deleteTopic,
  getConsumerLag,
  partitionForKey,
  topology,
  unpackEnvelope,
} from '@seatlock/messaging';
import { decodeEvent, encodeCommand, keyForCommand } from '@seatlock/seat-map-codec';
import { RUN_ID, brokers, health, killGroup, spawnService, waitFor } from './test-helpers.js';

const WORKFLOW_PORT = 3003;
const WRITER_PORT = 3004;
const PREFIX = `t-${RUN_ID}.`;
const WORKFLOW_PURPOSE = `holds-${RUN_ID}`;
const WORKFLOW_GROUP = consumerGroup('workflow', WORKFLOW_PURPOSE);
// workflow also starts the saga consumer: give it a run-scoped group, never the shared one.
const SAGA_PURPOSE = `saga-${RUN_ID}`;
// ...and run-scoped saga topics: this test must never touch the shared saga.v1 / saga-commands.v1.
const SAGA_TOPIC = `seatlock.test.saga.${RUN_ID}`;
const SAGA_COMMANDS_TOPIC = `seatlock.test.saga-commands.${RUN_ID}`;
// ...and private events/snapshots, so setup never replays the shared events.v1 history.
const EVENTS_TOPIC = `seatlock.test.events.${RUN_ID}`;
const SNAPSHOTS_TOPIC = `seatlock.test.snapshots.${RUN_ID}`;
const meta = { correlationId: RUN_ID, causationId: RUN_ID };

interface Seen {
  readonly event: DomainEvent;
  readonly offset: number;
  readonly causationId: string;
}

// One long-lived reader for the whole run, instead of a replayPartitionToEnd per poll:
// that one-shot reader's disconnect() can deadlock when the partition is appended to
// while it finishes (reproduced; reported in task-8-report.md) -- which is exactly
// what happens here when a timer fires mid-poll.
const READER_GROUP = consumerGroup('test', `workflow-expiry-${RUN_ID}`);
const seen: Seen[] = [];
const reader = new EventConsumer({
  brokers: brokers(),
  groupId: READER_GROUP,
  topic: EVENTS_TOPIC,
  onMessage: async (m) => {
    if (!m.value) return;
    const envelope = unpackEnvelope(m.value);
    const event = decodeEvent(envelope);
    if (event?.performanceId.startsWith(RUN_ID)) seen.push({ event, offset: m.offset, causationId: envelope.causationId });
  },
});

function eventsFor(performanceId: string): Seen[] {
  return seen.filter((s) => s.event.performanceId === performanceId);
}

function eventually(performanceId: string, pred: (s: Seen) => boolean, timeoutMs: number, what: string): Promise<Seen> {
  return waitFor(() => eventsFor(performanceId).find(pred), timeoutMs, what);
}

const isType =
  (type: DomainEvent['type'], holdId: string) =>
  (s: Seen): boolean =>
    s.event.type === type && 'holdId' in s.event && s.event.holdId === holdId;

async function workflowLag(): Promise<number> {
  return (await getConsumerLag({ brokers: brokers(), groupId: WORKFLOW_GROUP, topic: EVENTS_TOPIC })).total;
}

/** Every events.v1 message processed AND its offset committed by workflow. */
async function waitWorkflowCaughtUp(timeoutMs: number): Promise<void> {
  await waitFor(async () => ((await workflowLag()) === 0 ? true : undefined), timeoutMs, 'workflow lag 0');
}

function startWorkflow(): ChildProcess {
  return spawnService('@seatlock/workflow', {
    PORT: String(WORKFLOW_PORT),
    WORK_QUEUE_PREFIX: PREFIX,
    WORKFLOW_GROUP_PURPOSE: WORKFLOW_PURPOSE,
    WORKFLOW_SAGA_GROUP_PURPOSE: SAGA_PURPOSE,
    WORKFLOW_EVENTS_TOPIC: EVENTS_TOPIC,
    WORKFLOW_SAGA_TOPIC: SAGA_TOPIC,
    WORKFLOW_SAGA_COMMANDS_TOPIC: SAGA_COMMANDS_TOPIC,
  });
}

describe('hold expiry end to end', () => {
  let writer: ChildProcess | undefined;
  let workflow: ChildProcess | undefined;
  const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
  let readerStarted = false;

  async function send(command: Command): Promise<string> {
    const packed = encodeCommand(command, meta);
    const key = keyForCommand(command);
    await producer.send(COMMANDS_TOPIC, key, packed, partitionForKey(key, DEV_PARTITION_COUNT));
    return packed.eventId;
  }

  const hold = (performanceId: string, holdId: string, ttlSeconds: number) =>
    send({ type: 'HoldSeats', performanceId, seatIds: ['A-1'], holdId, requestedAtMs: Date.now(), ttlSeconds });

  // Same partition count as events.v1: the saga consumer co-partitions them (and asserts it).
  beforeAll(async () => {
    await createTopic(brokers(), EVENTS_TOPIC, DEV_PARTITION_COUNT);
    await createTopic(brokers(), SNAPSHOTS_TOPIC, DEV_PARTITION_COUNT);
    await createTopic(brokers(), SAGA_TOPIC, DEV_PARTITION_COUNT);
    await createTopic(brokers(), SAGA_COMMANDS_TOPIC, DEV_PARTITION_COUNT);
  });

  afterAll(async () => {
    await killGroup(workflow);
    await killGroup(writer);
    await reader.stop();
    await producer.disconnect();
    const { queues } = topology(PREFIX);
    const cleanup = new WorkQueue({ prefix: PREFIX });
    await cleanup.connect([queues.holdExpire, queues.notifyEmail, queues.paymentCharge, queues.paymentRefund, queues.paymentTimeout]);
    await cleanup.destroyTopologyAndClose();
    if (workflow) {
      // groups only exist once workflow ran
      await deleteConsumerGroup(brokers(), WORKFLOW_GROUP);
      await deleteConsumerGroup(brokers(), consumerGroup('workflow', SAGA_PURPOSE));
    }
    if (readerStarted) await deleteConsumerGroup(brokers(), READER_GROUP);
    await deleteTopic(brokers(), EVENTS_TOPIC);
    await deleteTopic(brokers(), SNAPSHOTS_TOPIC);
    await deleteTopic(brokers(), SAGA_TOPIC);
    await deleteTopic(brokers(), SAGA_COMMANDS_TOPIC);
  }, 60_000);

  it('frees the seat after the TTL, ignores stale expiries, survives a workflow restart', async () => {
    // Shared writer group + fixed ports: refuse to run next to a developer's own services.
    expect(await health(WRITER_PORT), 'port 3004 already serving -- stop your seat-writer').toBeUndefined();
    expect(await health(WORKFLOW_PORT), 'port 3003 already serving -- stop your workflow').toBeUndefined();

    // performanceId == Kafka key; holdIds are also idempotency keys, deduped per partition
    // across runs via snapshots -- so both must be unique per run.
    const perfA = `${RUN_ID}-basic`;
    const perfB = `${RUN_ID}-restart`;
    const [h1, h2, h3] = ['h1', 'h2', 'h3'].map((h) => `${RUN_ID}-${h}`) as [string, string, string];
    const needed = [perfA, perfB].map((p) => partitionForKey(p, DEV_PARTITION_COUNT));

    await producer.connect();
    await reader.start();
    readerStarted = true;
    let t = Date.now();
    writer = spawnService('@seatlock/seat-writer', {
      PORT: String(WRITER_PORT),
      SEAT_WRITER_EVENTS_TOPIC: EVENTS_TOPIC,
      SEAT_WRITER_SNAPSHOTS_TOPIC: SNAPSHOTS_TOPIC,
    });
    // /health is up before partitions are restored; wait for readiness, not liveness.
    // Up to ~6s extra if a previous run SIGKILLed a writer (dead member's session timeout).
    await waitFor(
      async () => {
        const ready = (await health(WRITER_PORT))?.['readyPartitions'];
        return Array.isArray(ready) && needed.every((p) => ready.includes(p)) ? true : undefined;
      },
      150_000,
      'seat-writer partitions ready',
    );
    console.info(`[expiry spec] seat-writer ready in ${Date.now() - t}ms`);

    t = Date.now();
    workflow = startWorkflow();
    await waitFor(() => health(WORKFLOW_PORT), 120_000, 'workflow health');
    // Fresh group replays all of events.v1 (re-arming historical TTL holds); let it settle
    // so later timersArmed readings reflect only this test's holds.
    // ponytail: replay time grows with every e2e run (events.v1 has infinite retention and the real
    // seat-writer can only write to it, so this spec cannot get a private topic). 300s fits ~20k
    // events; the real fix is a per-run events topic (seat-writer override) or pruning test data.
    await waitWorkflowCaughtUp(300_000);
    console.info(`[expiry spec] workflow up + caught up in ${Date.now() - t}ms`);

    for (const performanceId of [perfA, perfB]) {
      await send({
        type: 'SeedPerformance',
        performanceId,
        seats: [{ seatId: 'A-1', section: 's', priceTierId: 't' }],
        requestedAtMs: Date.now(),
      });
    }

    // 1) TTL expiry frees the seat for another holder.
    await hold(perfA, h1, 2);
    const held1 = await eventually(perfA, isType('SeatsHeld', h1), 30_000, 'SeatsHeld h1');
    expect(held1.event.type === 'SeatsHeld' && held1.event.expiresAtMs).toBeTypeOf('number');
    await eventually(perfA, isType('HoldExpired', h1), 60_000, 'HoldExpired h1');
    await hold(perfA, h2, 600);
    const second = await eventually(
      perfA,
      (s) => isType('SeatsHeld', h2)(s) || isType('SeatsHeldRejected', h2)(s),
      30_000,
      'outcome of hold h2',
    );
    expect(second.event.type).toBe('SeatsHeld');

    // 2) A stale/duplicate ExpireHold for h1 (clock well past its expiry) must not touch h2.
    const staleId = await send({ type: 'ExpireHold', performanceId: perfA, holdId: h1, nowMs: Date.now() + 10_000 });
    const stale = await eventually(perfA, (s) => s.causationId === staleId, 30_000, 'outcome of stale ExpireHold');
    expect(stale.event).toEqual({ type: 'HoldExpireRejected', performanceId: perfA, holdId: h1, reason: 'HOLD_NOT_FOUND' });
    expect(eventsFor(perfA).filter(isType('HoldExpired', h2))).toHaveLength(0);

    // 3) Kill workflow while h3's timer is pending in RabbitMQ; the restarted one fires it.
    const armedBefore = Number((await health(WORKFLOW_PORT))?.['timersArmed']);
    await hold(perfB, h3, 8);
    const held3 = await eventually(perfB, isType('SeatsHeld', h3), 30_000, 'SeatsHeld h3');
    const expiresAtMs = held3.event.type === 'SeatsHeld' ? held3.event.expiresAtMs : undefined;
    if (expiresAtMs === undefined) throw new Error('SeatsHeld h3 has no expiresAtMs');
    // Committed offset past SeatsHeld h3 => timer publish was confirmed (publish precedes
    // commit) AND the restart will not reprocess h3 -- so it cannot just re-arm from Kafka.
    await waitWorkflowCaughtUp(30_000);
    expect(Number((await health(WORKFLOW_PORT))?.['timersArmed'])).toBeGreaterThan(armedBefore);

    await killGroup(workflow);
    await waitFor(async () => ((await health(WORKFLOW_PORT)) === undefined ? true : undefined), 30_000, 'workflow down');
    // Timer fires at expiresAt + 1s margin: proves it was still pending when workflow died.
    expect(Date.now()).toBeLessThan(expiresAtMs);
    expect(eventsFor(perfB).filter(isType('HoldExpired', h3))).toHaveLength(0);

    t = Date.now();
    workflow = startWorkflow();
    await waitFor(() => health(WORKFLOW_PORT), 120_000, 'workflow health after restart');
    console.info(`[expiry spec] workflow restarted in ${Date.now() - t}ms`);
    await eventually(perfB, isType('HoldExpired', h3), 60_000, 'HoldExpired h3 after restart');
    expect((await health(WORKFLOW_PORT))?.['timersArmed']).toBe(0); // fired from RabbitMQ, not re-armed

    // h2 (600s TTL) is still held: nothing in this run expired it.
    expect(eventsFor(perfA).filter(isType('HoldExpired', h2))).toHaveLength(0);
  }, 600_000);
});
