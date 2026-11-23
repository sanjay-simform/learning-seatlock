// Proves docs/specs/phase-3-independent-projections.md's core property:
// Redis and Postgres projections run on independent Kafka consumer groups and
// each can be dropped and rebuilt without disturbing the other. Spawns the
// actual projector binary (not an in-process mock) against live Compose
// infra, on a dedicated throwaway topic (via PROJECTOR_EVENTS_TOPIC) so this
// test is fast (no replay of the real events.v1 topic's full history) and
// immune to unrelated concurrent activity on the shared broker.

import { ChildProcess, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, describe, expect, it } from 'vitest';
import {
  KafkaProducer,
  consumerGroup,
  getConsumerLag,
  deleteConsumerGroup,
  createRedisClient,
  seatMapRedisKey,
  orderRedisKey,
  createTopic as createTopicAdmin,
  deleteTopic as deleteTopicAdmin,
} from '@seatlock/messaging';
import { createDataSource, seatProjectionRepository, SeatProjectionEntity } from '@seatlock/persistence';
import { encodeSagaEvent } from '@seatlock/checkout-codec';
import { encodeEvent, parseSeatMapHash } from '@seatlock/seat-map-codec';
import type { DomainEvent, SagaEvent } from '@seatlock/domain';

// brokers()/testRunId() duplicate apps/seat-writer/test/test-helpers.ts on
// purpose: Nx tags forbid one app's test importing from another app's test
// directory (conventions.md's dependency table).
function brokers(): string {
  return process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
}

function testRunId(): string {
  return process.env['TEST_RUN_ID'] ?? `local-${randomUUID().slice(0, 8)}`;
}

const PARTITION = 0;
const HEALTH_URL = 'http://localhost:3002/health';
const topic = `seatlock.test.projector.${testRunId()}`;
const sagaTopic = `seatlock.test.projector.saga.${testRunId()}`;

async function createTopic(): Promise<void> {
  await createTopicAdmin(brokers(), topic, 1);
  await createTopicAdmin(brokers(), sagaTopic, 1);
}

async function deleteTopic(): Promise<void> {
  await deleteTopicAdmin(brokers(), topic);
  await deleteTopicAdmin(brokers(), sagaTopic);
}

// Invoke the nx binary directly (not `pnpm nx ...`) -- found by actually
// running this: pnpm doesn't reliably stay as a stable parent of the process
// it hands off to, so a `pnpm`-rooted process-group kill can miss the actual
// worker (or target a pid that's already gone). detached: true + killing the
// negative pid is still needed on top of that: nx's own serve executor
// spawns a nested node worker to run the built app, and signalling only the
// top-level nx process does not kill that worker.
const REPO_ROOT = path.resolve(fileURLToPath(new URL('.', import.meta.url)), '../../..');
const NX_BIN = path.join(REPO_ROOT, 'node_modules/.bin/nx');

// This test itself runs under `nx run @seatlock/projector:test`, which
// injects NX_* task-tracking env vars into process.env. Inheriting those into
// the spawned `nx run ...:serve` child makes Nx think it's a nested
// re-invocation of the same task chain and refuse it ("Recursive task
// invocation detected") -- found by actually running this test with stdio
// inherited to see the real error instead of a bare health-check timeout.
function childEnv(overrides: Record<string, string>): NodeJS.ProcessEnv {
  const env = Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith('NX_')));
  return { ...env, ...overrides };
}

function spawnProjector(): ChildProcess {
  return spawn(NX_BIN, ['run', '@seatlock/projector:serve'], {
    cwd: REPO_ROOT,
    stdio: 'ignore',
    detached: true,
    env: childEnv({ KAFKA_BROKERS: brokers(), PROJECTOR_EVENTS_TOPIC: topic, PROJECTOR_SAGA_TOPIC: sagaTopic }),
  });
}

function killGroup(proc: ChildProcess, signal: NodeJS.Signals): Promise<void> {
  return new Promise((resolve) => {
    if (proc.exitCode !== null || !proc.pid) {
      resolve();
      return;
    }
    proc.once('exit', () => resolve());
    try {
      process.kill(-proc.pid, signal);
    } catch {
      resolve(); // already gone
    }
  });
}

async function waitForHealth(): Promise<void> {
  for (let i = 0; i < 100; i++) {
    try {
      const res = await fetch(HEALTH_URL);
      if (res.ok) return;
    } catch {
      // not up yet
    }
    await new Promise((r) => setTimeout(r, 200));
  }
  throw new Error('projector did not become healthy in time');
}

// Lag 0 on both groups = every published event was handled AND committed
// (manual commit-after-success), so a following assertion is not racing the consumer.
async function drained(groups: readonly string[], onTopic: string = topic): Promise<boolean> {
  for (const groupId of groups) {
    const lag = await getConsumerLag({ brokers: brokers(), groupId, topic: onTopic });
    if (lag.total !== 0) return false;
  }
  return true;
}

async function waitFor(check: () => Promise<boolean>, timeoutMs = 15_000): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await check()) return;
    await new Promise((r) => setTimeout(r, 200));
  }
  throw new Error('condition not met in time');
}

describe('independent Redis/Postgres projections', () => {
  let projector: ChildProcess | undefined;
  const dataSource = createDataSource();
  const redis = createRedisClient();

  afterAll(async () => {
    if (projector) await killGroup(projector, 'SIGKILL');
    if (dataSource.isInitialized) await dataSource.destroy();
    redis.disconnect();
    await deleteTopic();
  }, 20_000);

  it('projects to both stores, and each is independently rebuildable without disturbing the other', async () => {
    await createTopic();
    await dataSource.initialize();
    const repo = seatProjectionRepository(dataSource);

    const performanceId = `${testRunId()}-projector-indep`;
    const holdId = randomUUID();
    const meta = { correlationId: 'c', causationId: 'c' };

    const seeded: DomainEvent = {
      type: 'PerformanceSeeded',
      performanceId,
      seats: [{ seatId: 'A-1', section: 'orchestra', priceTierId: 'tier-standard' }],
    };
    const held: DomainEvent = {
      type: 'SeatsHeld',
      performanceId,
      seatIds: ['A-1'],
      holdId,
      heldAtMs: Date.now(),
    };

    const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
    await producer.connect();
    await producer.send(topic, performanceId, encodeEvent(seeded, meta), PARTITION);
    await producer.send(topic, performanceId, encodeEvent(held, meta), PARTITION);

    projector = spawnProjector();
    await waitForHealth();

    // 1. Baseline correctness (also the first-ever proof the projector works
    //    against real infra): both stores reach the held state.
    await waitFor(async () => {
      const rows = await repo.findByPerformance(performanceId);
      return rows.length === 1 && rows[0]?.status === 'HELD' && rows[0]?.holdId === holdId;
    });
    await waitFor(async () => {
      const hash = await redis.hgetall(seatMapRedisKey(performanceId));
      return hash['A-1.status'] === 'HELD' && hash['A-1.holdId'] === holdId;
    });

    const redisGroup = consumerGroup('projector', 'seatmap-redis');
    const postgresGroup = consumerGroup('projector', 'seatmap-postgres');
    const groups = [redisGroup, postgresGroup];

    // 1b. HoldExpired frees the seat in both stores (spec §5 "projection updated").
    //     Encoded once so the redelivery below is byte-identical (same eventId).
    const expired = encodeEvent({ type: 'HoldExpired', performanceId, seatIds: ['A-1'], holdId }, meta);
    const assertAvailable = async () => {
      const rows = await repo.findByPerformance(performanceId);
      expect(rows.map((r) => ({ status: r.status, holdId: r.holdId }))).toEqual([{ status: 'AVAILABLE', holdId: null }]);
      const seat = parseSeatMapHash(await redis.hgetall(seatMapRedisKey(performanceId)))['A-1'];
      expect(seat).toMatchObject({ status: 'AVAILABLE', holdId: null });
    };
    await producer.send(topic, performanceId, expired, PARTITION);
    await waitFor(() => drained(groups));
    await assertAvailable();

    // 1c. Redelivery: the same HoldExpired again leaves both stores unchanged.
    const redisHashOnce = await redis.hgetall(seatMapRedisKey(performanceId));
    await producer.send(topic, performanceId, expired, PARTITION);
    await waitFor(() => drained(groups));
    await assertAvailable();
    expect(await redis.hgetall(seatMapRedisKey(performanceId))).toEqual(redisHashOnce);

    const redisHashBefore = await redis.hgetall(seatMapRedisKey(performanceId));
    const lagBefore = await getConsumerLag({ brokers: brokers(), groupId: redisGroup, topic });
    const redisCommittedBefore = lagBefore.partitions.find((p) => p.partition === PARTITION)?.committedOffset;

    // 2. Simulate a crash (SIGKILL, not a graceful stop -- rebuild-from-zero
    //    has to work after an ungraceful death, the realistic failure mode),
    //    lose the Postgres data, delete ONLY the postgres group, and restart
    //    -- proves rebuild-from-zero works for one store without the redis
    //    group's committed offset moving at all (a private topic makes this
    //    deterministic: nothing else can produce to it, so any offset
    //    movement can only come from this test's own actions).
    //    deleteConsumerGroup retries through the broker's transient "group
    //    is not empty" window (session.timeout.ms after a SIGKILL, not an
    //    immediate LeaveGroup) -- found by actually running this test.
    await killGroup(projector, 'SIGKILL');
    await dataSource.getRepository(SeatProjectionEntity).delete({ performanceId });
    await deleteConsumerGroup(brokers(), postgresGroup);

    projector = spawnProjector();
    await waitForHealth();

    // Rebuilt from zero (seed, held, expired, expired): lag 0 on the postgres
    // group, not a status check -- the seed alone already reads AVAILABLE.
    await waitFor(() => drained([postgresGroup]));
    await assertAvailable();

    const redisHashAfter = await redis.hgetall(seatMapRedisKey(performanceId));
    const lagAfter = await getConsumerLag({ brokers: brokers(), groupId: redisGroup, topic });
    const redisCommittedAfter = lagAfter.partitions.find((p) => p.partition === PARTITION)?.committedOffset;

    expect(redisHashAfter).toEqual(redisHashBefore); // untouched values
    expect(redisCommittedAfter).toBe(redisCommittedBefore); // group never re-ran

    await producer.disconnect();
  }, 60_000);

  it('orders read model and SOLD/CANCELLED seats rebuild from zero, each group independently', async () => {
    // Runs on the projector the previous test left up (all three groups, run-scoped topics).
    expect(projector).toBeDefined();
    if (!projector) return;
    const repo = seatProjectionRepository(dataSource);
    const meta = { correlationId: 'c2', causationId: 'c2' };
    const performanceId = `${testRunId()}-projector-orders`;
    const orderId = `order-${randomUUID()}`;
    const holdId = randomUUID();
    const ref = { orderId, performanceId };
    const ordersGroup = consumerGroup('projector', 'orders-redis');
    const redisGroup = consumerGroup('projector', 'seatmap-redis');
    const postgresGroup = consumerGroup('projector', 'seatmap-postgres');

    const sagaEvents: SagaEvent[] = [
      { type: 'CheckoutStarted', ...ref, holdId, paymentToken: 'tok', amountCents: 1000 },
      { type: 'PaymentRequested', ...ref, attempt: 1 },
      { type: 'PaymentSucceeded', ...ref },
      { type: 'ConfirmRequested', ...ref, holdId },
      { type: 'OrderConfirmed', ...ref, seatIds: ['A-1'] },
    ];
    // Per the Task 2 ruling: ReservationConfirmed / PerformanceCancelled were never projected live.
    const seatEvents: DomainEvent[] = [
      {
        type: 'PerformanceSeeded',
        performanceId,
        seats: [
          { seatId: 'A-1', section: 'orchestra', priceTierId: 'tier-standard' },
          { seatId: 'A-2', section: 'orchestra', priceTierId: 'tier-standard' },
        ],
      },
      { type: 'SeatsHeld', performanceId, seatIds: ['A-1', 'A-2'], holdId, heldAtMs: Date.now() },
      { type: 'ReservationConfirmed', performanceId, seatIds: ['A-1'], holdId },
      { type: 'PerformanceCancelled', performanceId, seatIds: ['A-2'] },
    ];

    const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
    await producer.connect();
    for (const e of sagaEvents) await producer.send(sagaTopic, performanceId, encodeSagaEvent(e, meta), PARTITION);
    // Redelivery of the final fact: the hash must not change.
    const confirmed = encodeSagaEvent(sagaEvents[4] as SagaEvent, meta);
    await producer.send(sagaTopic, performanceId, confirmed, PARTITION);
    await producer.send(sagaTopic, performanceId, confirmed, PARTITION);
    for (const e of seatEvents) await producer.send(topic, performanceId, encodeEvent(e, meta), PARTITION);

    const assertSeats = async () => {
      const rows = await repo.findByPerformance(performanceId);
      expect(Object.fromEntries(rows.map((r) => [r.seatId, r.status]))).toEqual({ 'A-1': 'SOLD', 'A-2': 'CANCELLED' });
      const seats = parseSeatMapHash(await redis.hgetall(seatMapRedisKey(performanceId)));
      expect({ a1: seats['A-1']?.status, a2: seats['A-2']?.status }).toEqual({ a1: 'SOLD', a2: 'CANCELLED' });
    };
    await waitFor(async () => (await drained([ordersGroup], sagaTopic)) && (await drained([redisGroup, postgresGroup])));

    const orderBefore = await redis.hgetall(orderRedisKey(orderId));
    expect(orderBefore).toMatchObject({ status: 'CONFIRMED', performanceId, holdId });
    expect(Number(orderBefore['updatedAtMs'])).toBeGreaterThan(0);
    await assertSeats();

    // (a) Reset ONLY orders-redis: drop its read model + group, rebuild from zero, identical hash;
    //     the seat-map groups' offsets and Redis hash are untouched.
    const seatHashBefore = await redis.hgetall(seatMapRedisKey(performanceId));
    const committed = async (groupId: string) =>
      (await getConsumerLag({ brokers: brokers(), groupId, topic })).partitions.find((p) => p.partition === PARTITION)?.committedOffset;
    const seatOffsetsBefore = [await committed(redisGroup), await committed(postgresGroup)];
    await killGroup(projector, 'SIGKILL');
    await redis.del(orderRedisKey(orderId));
    await deleteConsumerGroup(brokers(), ordersGroup);
    projector = spawnProjector();
    await waitForHealth();
    await waitFor(() => drained([ordersGroup], sagaTopic));
    expect(await redis.hgetall(orderRedisKey(orderId))).toEqual(orderBefore);
    expect(await redis.hgetall(seatMapRedisKey(performanceId))).toEqual(seatHashBefore);
    expect([await committed(redisGroup), await committed(postgresGroup)]).toEqual(seatOffsetsBefore);

    // (b) Rebuild both seat-map stores from zero: SOLD / CANCELLED survive (Postgres markSold /
    //     markCancelled exercised live for the first time).
    await killGroup(projector, 'SIGKILL');
    await dataSource.getRepository(SeatProjectionEntity).delete({ performanceId });
    await redis.del(seatMapRedisKey(performanceId));
    await deleteConsumerGroup(brokers(), postgresGroup);
    await deleteConsumerGroup(brokers(), redisGroup);
    projector = spawnProjector();
    await waitForHealth();
    await waitFor(() => drained([redisGroup, postgresGroup]));
    await assertSeats();
    expect(await redis.hgetall(orderRedisKey(orderId))).toEqual(orderBefore);

    await producer.disconnect();
  }, 90_000);
});
