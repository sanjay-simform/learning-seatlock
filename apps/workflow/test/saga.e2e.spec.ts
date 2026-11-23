// Phase 5 proof: the checkout saga end to end against live Compose infra (Kafka, RabbitMQ, Redis,
// Postgres) with the real seat-writer, projector and workflow binaries. Every assertion reads STATE:
// the Redis order/seat-map hashes (projector), the mock PSP's ledger (GET /psp/:id on workflow),
// the run-scoped saga.v1 log, RabbitMQ DLQ depth -- never logs.
// Isolation: run-scoped events/snapshots/saga topics, RabbitMQ prefix, workflow groups and performanceIds; the shared
// commands topic is used as-is (the real seat-writer group owns it).
// Each scenario has its own performance + orders, so one failing `it` cannot poison the next.

import type { ChildProcess } from 'node:child_process';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { Command, SagaEvent } from '@seatlock/domain';
import {
  COMMANDS_TOPIC,
  DEV_PARTITION_COUNT,
  KafkaProducer,
  WorkQueue,
  consumerGroup,
  createRedisClient,
  createTopic,
  deleteConsumerGroup,
  deleteTopic,
  getConsumerLag,
  orderRedisKey,
  partitionForKey,
  replayPartitionToEnd,
  seatMapRedisKey,
  topology,
  unpackEnvelope,
} from '@seatlock/messaging';
import { encodeCommand, keyForCommand } from '@seatlock/seat-map-codec';
import { decodeSagaEvent, encodeSagaCommand, keyForSagaCommand, type SagaCommand } from '@seatlock/checkout-codec';
import type { PspSnapshot } from '../src/app/psp/mock-psp.js';
import { RUN_ID, brokers, health, killGroup, spawnService, waitFor } from './test-helpers.js';

const PROJECTOR_PORT = 3002;
const WORKFLOW_PORT = 3003;
const WRITER_PORT = 3004;
const PREFIX = `t-${RUN_ID}.`;
const HOLDS_PURPOSE = `holds-${RUN_ID}`;
const SAGA_PURPOSE = `saga-${RUN_ID}`;
const SAGA_GROUP = consumerGroup('workflow', SAGA_PURPOSE);
const SAGA_TOPIC = `seatlock.test.saga.${RUN_ID}`;
// Private events/snapshots: the test writer starts empty, so setup never replays dev history (events.v1 grew to ~40k).
const EVENTS_TOPIC = `seatlock.test.events.${RUN_ID}`;
const SNAPSHOTS_TOPIC = `seatlock.test.snapshots.${RUN_ID}`;
const SAGA_COMMANDS_TOPIC = `seatlock.test.saga-commands.${RUN_ID}`;
// projector's orders group has no override: it keeps its shared name, but reads this run's private topic.
const { queues } = topology(PREFIX);
const ALL_QUEUES = [queues.holdExpire, queues.notifyEmail, queues.paymentCharge, queues.paymentRefund, queues.paymentTimeout];

// Workflow env: 1.5s payment timeout (3 attempts ~4.5s); HOLD_TTL_SECONDS=3 makes tok_slow answer
// after 4s (HOLD_TTL+1s), i.e. after a 3s hold has expired.
const WORKFLOW_ENV = {
  PORT: String(WORKFLOW_PORT),
  WORK_QUEUE_PREFIX: PREFIX,
  WORKFLOW_GROUP_PURPOSE: HOLDS_PURPOSE,
  WORKFLOW_SAGA_GROUP_PURPOSE: SAGA_PURPOSE,
  WORKFLOW_EVENTS_TOPIC: EVENTS_TOPIC,
  WORKFLOW_SAGA_TOPIC: SAGA_TOPIC,
  WORKFLOW_SAGA_COMMANDS_TOPIC: SAGA_COMMANDS_TOPIC,
  PAYMENT_TIMEOUT_MS: '1500',
  HOLD_TTL_SECONDS: '3',
};

const SHORT_TTL = 3;
const LONG_TTL = 600;
const STATE_TIMEOUT = 60_000;


describe('checkout saga end to end', () => {
  let writer: ChildProcess | undefined;
  let projector: ChildProcess | undefined;
  let workflow: ChildProcess | undefined;
  const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
  const redis = createRedisClient();
  const meta = (id: string) => ({ correlationId: `${RUN_ID}-${id}`, causationId: `${RUN_ID}-${id}` });

  async function sendCommand(command: Command): Promise<void> {
    const key = keyForCommand(command);
    await producer.send(COMMANDS_TOPIC, key, encodeCommand(command, meta(key)), partitionForKey(key, DEV_PARTITION_COUNT));
  }

  async function sendSagaCommand(command: SagaCommand): Promise<void> {
    const key = keyForSagaCommand(command);
    await producer.send(SAGA_COMMANDS_TOPIC, key, encodeSagaCommand(command, meta(command.orderId)), partitionForKey(key, DEV_PARTITION_COUNT));
  }

  const seatId = (i: number) => `A-${i}`;

  async function seed(performanceId: string, seats: number): Promise<void> {
    await sendCommand({
      type: 'SeedPerformance',
      performanceId,
      seats: Array.from({ length: seats }, (_, i) => ({ seatId: seatId(i + 1), section: 's', priceTierId: 't' })),
      requestedAtMs: Date.now(),
    });
  }

  const seatStatus = async (performanceId: string, seat: string) =>
    (await redis.hget(seatMapRedisKey(performanceId), `${seat}.status`)) ?? undefined;
  const orderStatus = async (orderId: string) => (await redis.hget(orderRedisKey(orderId), 'status')) ?? undefined;

  async function psp(orderId: string): Promise<PspSnapshot> {
    const res = await fetch(`http://localhost:${WORKFLOW_PORT}/psp/${encodeURIComponent(orderId)}`);
    if (!res.ok) throw new Error(`GET /psp/${orderId} -> ${res.status}`);
    return (await res.json()) as PspSnapshot;
  }

  function waitSeat(performanceId: string, seat: string, status: string, timeoutMs = STATE_TIMEOUT) {
    return waitFor(async () => ((await seatStatus(performanceId, seat)) === status ? true : undefined), timeoutMs, `${performanceId}/${seat} ${status}`);
  }

  function waitOrder(orderId: string, status: string, timeoutMs = STATE_TIMEOUT) {
    return waitFor(async () => ((await orderStatus(orderId)) === status ? true : undefined), timeoutMs, `order ${orderId} ${status}`);
  }

  /** Hold seat `seat` and start a checkout for it once the hold is projected. */
  async function checkout(o: { performanceId: string; seat: string; orderId: string; token: string; ttlSeconds: number }): Promise<string> {
    const holdId = `${o.orderId}-hold`;
    await sendCommand({ type: 'HoldSeats', performanceId: o.performanceId, seatIds: [o.seat], holdId, requestedAtMs: Date.now(), ttlSeconds: o.ttlSeconds });
    await waitSeat(o.performanceId, o.seat, 'HELD');
    await sendSagaCommand({ type: 'StartCheckout', orderId: o.orderId, performanceId: o.performanceId, holdId, paymentToken: o.token, amountCents: 1000 });
    return holdId;
  }

  /** Saga facts for `orderId`, read back from the run-scoped saga.v1 (the saga's own log). */
  async function sagaFacts(performanceId: string, orderId: string): Promise<SagaEvent[]> {
    const out: SagaEvent[] = [];
    await replayPartitionToEnd({
      brokers: brokers(),
      topic: SAGA_TOPIC,
      partition: partitionForKey(performanceId, DEV_PARTITION_COUNT),
      fromOffset: 0,
      onMessage: (m) => {
        const e = m.value ? decodeSagaEvent(unpackEnvelope(m.value)) : undefined;
        if (e?.orderId === orderId) out.push(e);
      },
    });
    return out;
  }
  const count = (facts: readonly SagaEvent[], type: SagaEvent['type']) => facts.filter((e) => e.type === type).length;
  const refundReasons = (facts: readonly SagaEvent[]) =>
    facts.flatMap((e) => (e.type === 'RefundRequested' ? [e.reason] : []));

  /** Facts once every saga input so far has been decided (saga group lag 0 on both input topics). */
  async function settledFacts(performanceId: string, orderId: string): Promise<SagaEvent[]> {
    await lagZero(SAGA_GROUP, SAGA_COMMANDS_TOPIC, 30_000);
    await lagZero(SAGA_GROUP, EVENTS_TOPIC, 30_000);
    return sagaFacts(performanceId, orderId);
  }

  async function lagZero(groupId: string, topic: string, timeoutMs: number): Promise<void> {
    await waitFor(async () => ((await getConsumerLag({ brokers: brokers(), groupId, topic })).total === 0 ? true : undefined), timeoutMs, `${groupId} lag 0 on ${topic}`);
  }

  async function startWorkflow(): Promise<void> {
    const t = Date.now();
    workflow = spawnService('@seatlock/workflow', WORKFLOW_ENV);
    // READY = every saga partition restored (one instance owns all of them).
    await waitFor(
      async () => {
        const saga = (await health(WORKFLOW_PORT))?.['saga'] as { readyPartitions?: number[] } | undefined;
        return saga?.readyPartitions?.length === DEV_PARTITION_COUNT ? true : undefined;
      },
      150_000,
      'workflow saga partitions ready',
    );
    console.info(`[saga e2e] workflow ready in ${Date.now() - t}ms`);
  }

  const timed = async (name: string, fn: () => Promise<void>) => {
    const t = Date.now();
    await fn();
    console.info(`[saga e2e] ${name}: ${Date.now() - t}ms`);
  };

  let portsWereFree = false;

  beforeAll(async () => {
    // Shared writer group + fixed ports: refuse to run next to a developer's own services.
    for (const port of [PROJECTOR_PORT, WORKFLOW_PORT, WRITER_PORT]) {
      expect(await health(port), `port ${port} already serving -- stop that service`).toBeUndefined();
    }
    portsWereFree = true;
    // Same partition count as the run events topic: the saga consumer co-partitions them (and asserts it).
    await createTopic(brokers(), EVENTS_TOPIC, DEV_PARTITION_COUNT);
    await createTopic(brokers(), SNAPSHOTS_TOPIC, DEV_PARTITION_COUNT);
    await createTopic(brokers(), SAGA_TOPIC, DEV_PARTITION_COUNT);
    await createTopic(brokers(), SAGA_COMMANDS_TOPIC, DEV_PARTITION_COUNT);
    await producer.connect();

    const t = Date.now();
    writer = spawnService('@seatlock/seat-writer', {
      PORT: String(WRITER_PORT),
      SEAT_WRITER_EVENTS_TOPIC: EVENTS_TOPIC,
      SEAT_WRITER_SNAPSHOTS_TOPIC: SNAPSHOTS_TOPIC,
    });
    projector = spawnService('@seatlock/projector', { PORT: String(PROJECTOR_PORT), PROJECTOR_EVENTS_TOPIC: EVENTS_TOPIC, PROJECTOR_SAGA_TOPIC: SAGA_TOPIC });
    await waitFor(
      async () => {
        const ready = (await health(WRITER_PORT))?.['readyPartitions'];
        return Array.isArray(ready) && ready.length === DEV_PARTITION_COUNT ? true : undefined;
      },
      150_000,
      'seat-writer partitions ready',
    );
    await waitFor(() => health(PROJECTOR_PORT), 150_000, 'projector health');
    console.info(`[saga e2e] seat-writer + projector ready in ${Date.now() - t}ms`);
    await startWorkflow();
    // Fresh saga/holds groups read the run events topic from earliest: let them catch up so timing-sensitive
    // scenarios (payment timeouts) are not queued behind history.
    const c = Date.now();
    await lagZero(SAGA_GROUP, EVENTS_TOPIC, 180_000);
    await lagZero(consumerGroup('workflow', HOLDS_PURPOSE), EVENTS_TOPIC, 180_000);
    console.info(`[saga e2e] workflow caught up on the run events topic in ${Date.now() - c}ms`);
  }, 600_000);

  afterAll(async () => {
    // Best effort: every step runs even if an earlier one fails; failures are reported together.
    const errors: unknown[] = [];
    const step = async (fn: () => unknown) => {
      try {
        await fn();
      } catch (err) {
        errors.push(err);
      }
    };
    await step(() => killGroup(workflow));
    await step(() => killGroup(projector));
    await step(() => killGroup(writer));
    await step(() => producer.disconnect());
    await step(() => redis.disconnect());
    await step(async () => {
      const cleanup = new WorkQueue({ prefix: PREFIX });
      await cleanup.connect(ALL_QUEUES);
      await cleanup.destroyTopologyAndClose();
    });
    if (workflow) {
      await step(() => deleteConsumerGroup(brokers(), consumerGroup('workflow', HOLDS_PURPOSE)));
      await step(() => deleteConsumerGroup(brokers(), SAGA_GROUP));
    }
    await step(() => deleteTopic(brokers(), EVENTS_TOPIC));
    await step(() => deleteTopic(brokers(), SNAPSHOTS_TOPIC));
    await step(() => deleteTopic(brokers(), SAGA_TOPIC));
    await step(() => deleteTopic(brokers(), SAGA_COMMANDS_TOPIC));
    // Only meaningful if the ports were ours: a busy port at start already failed beforeAll.
    if (portsWereFree) {
      for (const port of [PROJECTOR_PORT, WORKFLOW_PORT, WRITER_PORT]) {
        await step(async () => {
          if ((await health(port)) !== undefined) throw new Error(`port ${port} still serving after cleanup`);
        });
      }
    }
    if (errors.length > 0) throw new AggregateError(errors, `saga e2e cleanup: ${errors.length} step(s) failed`);
  }, 120_000);

  // "Exactly once" is proven on the saga's own facts (run-scoped saga.v1, read after the saga group
  // has decided every input). The mock PSP's *Count fields count executed charges/refunds (idempotent
  // by paymentId => <= 1); *Requests count deliveries. Its ledger is per process.

  it('tok_ok -> CONFIRMED, seat SOLD, one charge', async () => {
    const performanceId = `${RUN_ID}-ok`;
    const orderId = `${RUN_ID}-o-ok`;
    await seed(performanceId, 1);
    await checkout({ performanceId, seat: seatId(1), orderId, token: 'tok_ok', ttlSeconds: LONG_TTL });
    await waitOrder(orderId, 'CONFIRMED');
    await waitSeat(performanceId, seatId(1), 'SOLD');
    const facts = await settledFacts(performanceId, orderId);
    expect(count(facts, 'PaymentSucceeded')).toBe(1);
    expect(count(facts, 'OrderConfirmed')).toBe(1);
    expect(refundReasons(facts)).toEqual([]);
    expect(await psp(orderId)).toMatchObject({ charged: true, chargeCount: 1, refundCount: 0 });
  }, 120_000);

  it('tok_decline -> PAYMENT_FAILED, hold kept, then freed by hold expiry', async () => {
    const performanceId = `${RUN_ID}-decline`;
    const orderId = `${RUN_ID}-o-decline`;
    await seed(performanceId, 1);
    await checkout({ performanceId, seat: seatId(1), orderId, token: 'tok_decline', ttlSeconds: SHORT_TTL });
    await waitOrder(orderId, 'PAYMENT_FAILED');
    expect(await seatStatus(performanceId, seatId(1))).toBe('HELD'); // a decline never releases the hold itself
    await waitSeat(performanceId, seatId(1), 'AVAILABLE');
    const facts = await settledFacts(performanceId, orderId);
    expect(count(facts, 'PaymentFailed')).toBe(1);
    expect(count(facts, 'PaymentSucceeded')).toBe(0);
    expect(refundReasons(facts)).toEqual([]);
    expect(await psp(orderId)).toMatchObject({ charged: false, chargeCount: 0 });
    expect(await orderStatus(orderId)).toBe('PAYMENT_FAILED');
  }, 120_000);

  it('tok_flaky -> CONFIRMED despite transient PSP failures, one charge', async () => {
    const performanceId = `${RUN_ID}-flaky`;
    const orderId = `${RUN_ID}-o-flaky`;
    await seed(performanceId, 1);
    await checkout({ performanceId, seat: seatId(1), orderId, token: 'tok_flaky', ttlSeconds: LONG_TTL });
    await waitOrder(orderId, 'CONFIRMED');
    await waitSeat(performanceId, seatId(1), 'SOLD');
    const facts = await settledFacts(performanceId, orderId);
    expect(count(facts, 'PaymentSucceeded')).toBe(1);
    expect(count(facts, 'OrderConfirmed')).toBe(1);
    const view = await psp(orderId);
    expect(view.chargeRequests).toBeGreaterThanOrEqual(3); // two 503s, then the success
    expect(view).toMatchObject({ chargeCount: 1, refundCount: 0 });
  }, 120_000);

  it('tok_timeout -> 3 timeouts, refund finds nothing -> FAILED, never charged', async () => {
    const performanceId = `${RUN_ID}-timeout`;
    const orderId = `${RUN_ID}-o-timeout`;
    await seed(performanceId, 1);
    await checkout({ performanceId, seat: seatId(1), orderId, token: 'tok_timeout', ttlSeconds: LONG_TTL });
    await waitOrder(orderId, 'FAILED');
    const facts = await settledFacts(performanceId, orderId);
    expect(facts.flatMap((e) => (e.type === 'PaymentRequested' ? [e.attempt] : []))).toEqual([1, 2, 3]);
    expect(count(facts, 'PaymentUnknown')).toBe(1);
    expect(refundReasons(facts)).toEqual(['PAYMENT_UNKNOWN']);
    expect(count(facts, 'PaymentSucceeded')).toBe(0);
    expect(count(facts, 'OrderRefunded')).toBe(0);
    expect(await psp(orderId)).toMatchObject({ charged: false, chargeRequests: 3, chargeCount: 0, refundCount: 0 });
    expect(await seatStatus(performanceId, seatId(1))).not.toBe('SOLD');
  }, 120_000);

  it('tok_lost -> charged but unanswered -> PAYMENT_UNKNOWN refund of the real charge -> REFUNDED', async () => {
    const performanceId = `${RUN_ID}-lost`;
    const orderId = `${RUN_ID}-o-lost`;
    await seed(performanceId, 1);
    await checkout({ performanceId, seat: seatId(1), orderId, token: 'tok_lost', ttlSeconds: LONG_TTL });
    await waitOrder(orderId, 'REFUNDED');
    const facts = await settledFacts(performanceId, orderId);
    expect(refundReasons(facts)).toEqual(['PAYMENT_UNKNOWN']);
    expect(count(facts, 'OrderRefunded')).toBe(1);
    expect(count(facts, 'OrderConfirmed')).toBe(0);
    expect(await psp(orderId)).toMatchObject({ charged: true, refunded: true, chargeCount: 1, refundCount: 1 });
    expect(await seatStatus(performanceId, seatId(1))).not.toBe('SOLD');
  }, 120_000);

  it('tok_slow with a short hold -> payment lands after expiry -> REFUNDED once, never sold', async () => {
    const performanceId = `${RUN_ID}-slow`;
    const orderId = `${RUN_ID}-o-slow`;
    await seed(performanceId, 1);
    await checkout({ performanceId, seat: seatId(1), orderId, token: 'tok_slow', ttlSeconds: SHORT_TTL });
    await waitOrder(orderId, 'REFUNDED');
    await waitSeat(performanceId, seatId(1), 'AVAILABLE'); // hold expired; nothing confirmed it
    const facts = await settledFacts(performanceId, orderId);
    // The slow result (4s) races the 3rd payment timeout (4.5s). Result first: the confirm is rejected
    // -> exactly ['HOLD_LOST']. Timeout first: PAYMENT_UNKNOWN, plus LATE_PAYMENT if the success lands
    // while that refund is in flight. Either way one OrderRefunded and one refund at the PSP.
    const reasons = refundReasons(facts);
    const holdLost = reasons.length === 1 && reasons[0] === 'HOLD_LOST';
    const timeoutFirst = reasons.length > 0 && reasons.every((r) => r === 'PAYMENT_UNKNOWN' || r === 'LATE_PAYMENT');
    expect(holdLost || timeoutFirst, `refund reasons ${JSON.stringify(reasons)}`).toBe(true);
    expect(count(facts, 'OrderRefunded')).toBe(1);
    expect(count(facts, 'OrderConfirmed')).toBe(0);
    expect(await psp(orderId)).toMatchObject({ chargeCount: 1, refundCount: 1 });
    expect(await orderStatus(orderId)).toBe('REFUNDED');
  }, 120_000);

  it('tok_dup -> result reported twice -> exactly one OrderConfirmed', async () => {
    const performanceId = `${RUN_ID}-dup`;
    const orderId = `${RUN_ID}-o-dup`;
    await seed(performanceId, 1);
    await checkout({ performanceId, seat: seatId(1), orderId, token: 'tok_dup', ttlSeconds: LONG_TTL });
    await waitOrder(orderId, 'CONFIRMED');
    await waitSeat(performanceId, seatId(1), 'SOLD');
    const facts = await settledFacts(performanceId, orderId); // both results + ReservationConfirmed decided
    expect(count(facts, 'PaymentSucceeded')).toBe(1);
    expect(count(facts, 'OrderConfirmed')).toBe(1);
    expect(await psp(orderId)).toMatchObject({ chargeCount: 1, refundCount: 0 });
  }, 120_000);

  it('workflow SIGKILLed mid-payment -> restart -> CONFIRMED, one PaymentSucceeded, one OrderConfirmed', async () => {
    const performanceId = `${RUN_ID}-restart`;
    const orderId = `${RUN_ID}-o-restart`;
    await seed(performanceId, 1);
    await checkout({ performanceId, seat: seatId(1), orderId, token: 'tok_flaky', ttlSeconds: LONG_TTL });
    // Kill as soon as the order exists; the kill may land before or after the charge -- the
    // assertions below hold either way.
    await waitOrder(orderId, 'PENDING_PAYMENT', 30_000);
    await killGroup(workflow);
    await waitFor(async () => ((await health(WORKFLOW_PORT)) === undefined ? true : undefined), 30_000, 'workflow down');

    await startWorkflow();
    await waitOrder(orderId, 'CONFIRMED');
    await waitSeat(performanceId, seatId(1), 'SOLD');
    // PSP idempotency across a restart is by paymentId only, and the mock's ledger is per process
    // (reset by the restart), so the PSP cannot show a double charge here; the saga log can.
    const facts = await settledFacts(performanceId, orderId);
    expect(count(facts, 'PaymentSucceeded')).toBe(1);
    expect(count(facts, 'OrderConfirmed')).toBe(1);
    expect(refundReasons(facts)).toEqual([]);
  }, 300_000);

  it('CancelPerformance refunds every confirmed order and the late-paying pending one, exactly once each', async () => {
    const performanceId = `${RUN_ID}-cancel`;
    const N = 20;
    await seed(performanceId, N + 1);
    const ok = Array.from({ length: N }, (_, i) => `${RUN_ID}-o-cancel-${i + 1}`);
    const slow = `${RUN_ID}-o-cancel-slow`;
    await Promise.all(ok.map((orderId, i) => checkout({ performanceId, seat: seatId(i + 1), orderId, token: 'tok_ok', ttlSeconds: LONG_TTL })));
    await Promise.all(ok.map((orderId) => waitOrder(orderId, 'CONFIRMED')));
    // Pending when the cancel lands: tok_slow answers ~4s later (succeeds after cancel).
    await checkout({ performanceId, seat: seatId(N + 1), orderId: slow, token: 'tok_slow', ttlSeconds: LONG_TTL });
    await waitOrder(slow, 'PENDING_PAYMENT', 30_000);

    await sendCommand({ type: 'CancelPerformance', performanceId, requestedAtMs: Date.now() });
    const all = [...ok, slow];
    await Promise.all(all.map((orderId) => waitOrder(orderId, 'REFUNDED')));
    await Promise.all(Array.from({ length: N + 1 }, (_, i) => waitSeat(performanceId, seatId(i + 1), 'CANCELLED')));
    await lagZero(SAGA_GROUP, SAGA_COMMANDS_TOPIC, 30_000);
    await lagZero(SAGA_GROUP, EVENTS_TOPIC, 30_000);
    for (const orderId of ok) {
      const facts = await sagaFacts(performanceId, orderId);
      expect(refundReasons(facts), orderId).toEqual(['PERFORMANCE_CANCELLED']);
      expect(count(facts, 'OrderConfirmed'), orderId).toBe(1);
      expect(count(facts, 'OrderRefunded'), orderId).toBe(1);
      expect(await psp(orderId), orderId).toMatchObject({ chargeCount: 1, refundCount: 1 });
    }
    // The pending one: normally its payment lands after the cancel (no OrderConfirmed; confirm
    // rejected -> HOLD_LOST, or the timeout path PAYMENT_UNKNOWN/LATE_PAYMENT). If it was slow enough
    // to confirm before the cancel, it is refunded as PERFORMANCE_CANCELLED. This one assertion is
    // true for both legitimate paths and for nothing else.
    const facts = await sagaFacts(performanceId, slow);
    const reasons = refundReasons(facts);
    if (count(facts, 'OrderConfirmed') === 1) {
      expect(reasons).toEqual(['PERFORMANCE_CANCELLED']);
    } else {
      expect(count(facts, 'OrderConfirmed')).toBe(0);
      expect(reasons.length).toBeGreaterThan(0);
      expect(reasons.every((r) => r === 'HOLD_LOST' || r === 'LATE_PAYMENT' || r === 'PAYMENT_UNKNOWN'), JSON.stringify(reasons)).toBe(true);
    }
    expect(count(facts, 'OrderRefunded')).toBe(1);
    expect(await psp(slow)).toMatchObject({ chargeCount: 1, refundCount: 1 });
  }, 180_000);

  it('refund that keeps failing -> REFUND_STUCK + dead letter; requeue (./x dlq requeue path) -> REFUNDED', async () => {
    const performanceId = `${RUN_ID}-stuck`;
    const orderId = `${RUN_ID}-o-stuck`;
    await seed(performanceId, 1);
    await checkout({ performanceId, seat: seatId(1), orderId, token: 'tok_refund_fail', ttlSeconds: LONG_TTL });
    await waitOrder(orderId, 'CONFIRMED');
    await timed('refund retries exhausted', async () => {
      await sendCommand({ type: 'CancelPerformance', performanceId, requestedAtMs: Date.now() });
      await waitOrder(orderId, 'REFUND_STUCK', 90_000); // 1 + 3 retries: 1s + 5s + 30s
    });
    const wq = new WorkQueue({ prefix: PREFIX });
    await wq.connect([queues.paymentRefund]);
    try {
      expect(await wq.dlqDepth(queues.paymentRefund)).toBe(1);
      expect(await psp(orderId)).toMatchObject({ charged: true, refundRequests: 4, refundCount: 0 });
      // The exact call tools/scripts/src/dlq.ts makes for `./x dlq requeue payment.refund`.
      expect(await wq.requeueDlq(queues.paymentRefund)).toBe(1);
    } finally {
      await wq.close();
    }
    // 5th delivery succeeds at the PSP; that result resolves the stuck refund.
    await waitOrder(orderId, 'REFUNDED', 30_000);
    const facts = await settledFacts(performanceId, orderId);
    expect(refundReasons(facts)).toEqual(['PERFORMANCE_CANCELLED']);
    expect(count(facts, 'RefundStuck')).toBe(1);
    expect(count(facts, 'OrderRefunded')).toBe(1);
    expect(await psp(orderId)).toMatchObject({ refunded: true, refundRequests: 5, refundCount: 1 });
  }, 180_000);

  it('after all scenarios: saga healthy, no leftover dead letters', async () => {
    const saga = (await health(WORKFLOW_PORT))?.['saga'] as { readyPartitions?: number[] } | undefined;
    expect(saga?.readyPartitions).toHaveLength(DEV_PARTITION_COUNT);
    const wq = new WorkQueue({ prefix: PREFIX });
    await wq.connect(ALL_QUEUES);
    try {
      for (const q of ALL_QUEUES) expect(await wq.dlqDepth(q), q.dlq).toBe(0);
    } finally {
      await wq.close();
    }
  }, 30_000);
});
