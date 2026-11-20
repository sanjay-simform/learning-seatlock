// Phase 6 proof: the waiting room end to end against live Compose infra with the real workflow
// (single-writer host) and projector (Redis read model) binaries. Driven through Kafka directly:
// JoinQueue/LeaveQueue go to the run's private waiting-room commands topic (apps never import apps,
// so no api-gateway code here; tokens are covered by api-gateway's unit specs). Assertions read STATE
// only: the run's waiting-room facts topic (folded with the pure domain machine) and the Redis read
// model -- never logs, never sleeps.
// Isolation: every topic, workflow group, projector waiting-room group, RabbitMQ prefix and
// performanceId is run-scoped; the workflow's and projector's other consumers point at an empty
// run-scoped sink topic so they never replay shared history.
// Admission env (spawned workflow): tick 100ms, batch 3, capacity 5, TTL 3000ms. TTL rationale: the
// expiry scenario costs ~1 TTL; the FIFO/restart scenarios free slots with LeaveQueue (faster than
// waiting out TTLs, and tolerant of a TTL winning the race -- EXPIRED counts as "was admitted");
// the exact read-model checks run while the workflow is killed, so no TTL can race them.

import type { ChildProcess } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { isDeepStrictEqual } from 'node:util';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  initialWaitingRoomState,
  waitingRoomMachine,
  type WaitingRoomEvent,
  type WaitingRoomInput,
  type WaitingRoomState,
} from '@seatlock/domain';
import {
  DEV_PARTITION_COUNT,
  KafkaProducer,
  WorkQueue,
  consumerGroup,
  createRedisClient,
  createTopic,
  deleteConsumerGroup,
  deleteTopic,
  partitionForKey,
  replayPartitionToEnd,
  topology,
  unpackEnvelope,
  waitingRoomQueueKey,
  waitingRoomTicketKey,
} from '@seatlock/messaging';
import { decodeWaitingRoomEvent, encodeWaitingRoomCommand, keyForWaitingRoomCommand } from '@seatlock/waiting-room-codec';
import { RUN_ID, brokers, health, killGroup, spawnService, waitFor } from './test-helpers.js';

const PROJECTOR_PORT = 3002;
const WORKFLOW_PORT = 3003;
const PREFIX = `t-${RUN_ID}.`;
const WR_TOPIC = `seatlock.test.wr.${RUN_ID}`;
const WR_COMMANDS_TOPIC = `seatlock.test.wr-commands.${RUN_ID}`;
const SAGA_TOPIC = `seatlock.test.wr-saga.${RUN_ID}`;
const SAGA_COMMANDS_TOPIC = `seatlock.test.wr-saga-commands.${RUN_ID}`;
const SINK_TOPIC = `seatlock.test.wr-sink.${RUN_ID}`; // empty: events.v1 stand-in for the consumers we don't exercise
const ALL_TOPICS = [WR_TOPIC, WR_COMMANDS_TOPIC, SAGA_TOPIC, SAGA_COMMANDS_TOPIC, SINK_TOPIC];
const HOLDS_PURPOSE = `wr-holds-${RUN_ID}`;
const SAGA_PURPOSE = `wr-saga-${RUN_ID}`;
const WR_PURPOSE = `waiting-room-${RUN_ID}`;
const PROJECTOR_WR_PURPOSE = `waiting-room-redis-${RUN_ID}`;
const { queues } = topology(PREFIX);
const ALL_QUEUES = [queues.holdExpire, queues.notifyEmail, queues.paymentCharge, queues.paymentRefund, queues.paymentTimeout];

const CAPACITY = 5;
const WORKFLOW_ENV = {
  PORT: String(WORKFLOW_PORT),
  WORK_QUEUE_PREFIX: PREFIX,
  WORKFLOW_EVENTS_TOPIC: SINK_TOPIC,
  WORKFLOW_GROUP_PURPOSE: HOLDS_PURPOSE,
  WORKFLOW_SAGA_GROUP_PURPOSE: SAGA_PURPOSE,
  WORKFLOW_SAGA_TOPIC: SAGA_TOPIC,
  WORKFLOW_SAGA_COMMANDS_TOPIC: SAGA_COMMANDS_TOPIC,
  WORKFLOW_WAITING_ROOM_GROUP_PURPOSE: WR_PURPOSE,
  WORKFLOW_WAITING_ROOM_TOPIC: WR_TOPIC,
  WORKFLOW_WAITING_ROOM_COMMANDS_TOPIC: WR_COMMANDS_TOPIC,
  ADMISSION_TICK_MS: '100',
  ADMISSION_BATCH: '3',
  ADMISSION_CAPACITY: String(CAPACITY),
  ADMISSION_TTL_MS: '3000',
};
const PROJECTOR_ENV = {
  PORT: String(PROJECTOR_PORT),
  PROJECTOR_EVENTS_TOPIC: SINK_TOPIC,
  PROJECTOR_SAGA_TOPIC: SINK_TOPIC,
  PROJECTOR_WAITING_ROOM_TOPIC: WR_TOPIC,
  PROJECTOR_WAITING_ROOM_GROUP_PURPOSE: PROJECTOR_WR_PURPOSE,
};
const STATE_TIMEOUT = 60_000;

type Admitted = Extract<WaitingRoomEvent, { type: 'TicketAdmitted' }>;
type RedisDump = Record<string, Record<string, string> | [string, string][]>;

const ticketIds = (n: number, from = 1) => Array.from({ length: n }, (_, i) => `t${String(from + i).padStart(2, '0')}`);
const fold = (facts: readonly WaitingRoomEvent[]): WaitingRoomState => facts.reduce(waitingRoomMachine.apply, initialWaitingRoomState);
const admitted = (facts: readonly WaitingRoomEvent[]): Admitted[] => facts.filter((e): e is Admitted => e.type === 'TicketAdmitted');
const tickets = (facts: readonly WaitingRoomEvent[], performanceId: string) => fold(facts).performances[performanceId]?.tickets ?? {};
const countStatus = (facts: readonly WaitingRoomEvent[], performanceId: string, status: string) =>
  Object.values(tickets(facts, performanceId)).filter((t) => t.status === status).length;

/** Folds one fact at a time: the number of ADMITTED tickets after ANY fact never exceeds capacity. */
function maxAdmittedEver(facts: readonly WaitingRoomEvent[], performanceId: string): number {
  let state = initialWaitingRoomState;
  let max = 0;
  for (const e of facts) {
    state = waitingRoomMachine.apply(state, e);
    const n = Object.values(state.performances[performanceId]?.tickets ?? {}).filter((t) => t.status === 'ADMITTED').length;
    max = Math.max(max, n);
  }
  return max;
}

describe('waiting room end to end', () => {
  let projector: ChildProcess | undefined;
  let workflow: ChildProcess | undefined;
  const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
  const redis = createRedisClient();
  const perf = (name: string) => `${RUN_ID}-${name}`;

  async function send(input: WaitingRoomInput): Promise<void> {
    const key = keyForWaitingRoomCommand(input);
    const meta = { correlationId: randomUUID(), causationId: randomUUID() };
    await producer.send(WR_COMMANDS_TOPIC, key, encodeWaitingRoomCommand(input, meta), partitionForKey(key, DEV_PARTITION_COUNT));
  }

  async function join(performanceId: string, ids: readonly string[]): Promise<void> {
    for (const ticketId of ids) await send({ type: 'JoinQueue', performanceId, ticketId, nowMs: Date.now() }); // sequential: join order
  }

  /** The performance's facts, in log order, from the run's waiting-room topic (the host's own log). */
  async function facts(performanceId: string): Promise<WaitingRoomEvent[]> {
    const out: WaitingRoomEvent[] = [];
    await replayPartitionToEnd({
      brokers: brokers(),
      topic: WR_TOPIC,
      partition: partitionForKey(performanceId, DEV_PARTITION_COUNT),
      fromOffset: 0,
      onMessage: (m) => {
        const e = m.value ? decodeWaitingRoomEvent(unpackEnvelope(m.value)) : undefined;
        if (e?.performanceId === performanceId) out.push(e);
      },
    });
    return out;
  }

  function waitFacts(performanceId: string, ok: (f: WaitingRoomEvent[]) => boolean, what: string, timeoutMs = STATE_TIMEOUT) {
    return waitFor(async () => {
      const f = await facts(performanceId);
      return ok(f) ? f : undefined;
    }, timeoutMs, `${performanceId}: ${what}`);
  }

  /** Per ticket: once the read model shows it admitted (or already expired), send LeaveQueue to free its slot. */
  function leaveWhenAdmitted(performanceId: string, ids: readonly string[]): Promise<void[]> {
    return Promise.all(
      ids.map(async (ticketId) => {
        await waitFor(async () => {
          const s = await redis.hget(waitingRoomTicketKey(performanceId, ticketId), 'status');
          return s === 'ADMITTED' || s === 'EXPIRED' ? true : undefined;
        }, STATE_TIMEOUT, `${performanceId}/${ticketId} admitted`);
        await send({ type: 'LeaveQueue', performanceId, ticketId });
      }),
    );
  }

  /** What the projector must hold for this performance, derived from its facts alone. */
  function expectedReadModel(f: readonly WaitingRoomEvent[], performanceId: string): RedisDump {
    const out: RedisDump = {};
    const state = tickets(f, performanceId);
    const waiting = Object.entries(state)
      .filter(([, t]) => t.status === 'WAITING')
      .sort((a, b) => a[1].seq - b[1].seq)
      .map(([id, t]): [string, string] => [id, String(t.seq)]);
    if (waiting.length > 0) out[waitingRoomQueueKey(performanceId)] = waiting;
    for (const [id, t] of Object.entries(state)) {
      const hash: Record<string, string> = { status: t.status, seq: String(t.seq) };
      const joined = f.find((e) => e.type === 'QueueJoined' && e.ticketId === id);
      if (joined?.type === 'QueueJoined') hash['joinedAtMs'] = String(joined.joinedAtMs);
      const adm = admitted(f).find((e) => e.ticketId === id);
      if (adm) hash['admittedUntilMs'] = String(adm.admittedUntilMs);
      out[waitingRoomTicketKey(performanceId, id)] = hash;
    }
    return out;
  }

  /** Every wr:* key of the given performances (zset as [member, score] pairs, hashes as objects). */
  async function dumpReadModel(performanceIds: readonly string[]): Promise<RedisDump> {
    const out: RedisDump = {};
    for (const p of performanceIds) {
      const keys = [...(await redis.keys(`wr:ticket:${p}:*`)), ...(await redis.keys(waitingRoomQueueKey(p)))];
      for (const key of keys) {
        if (key === waitingRoomQueueKey(p)) {
          const flat = await redis.zrange(key, '0', '-1', 'WITHSCORES');
          const pairs: [string, string][] = [];
          for (let i = 0; i < flat.length; i += 2) pairs.push([flat[i] as string, flat[i + 1] as string]);
          out[key] = pairs;
        } else {
          out[key] = await redis.hgetall(key);
        }
      }
    }
    return out;
  }

  async function startWorkflow(): Promise<void> {
    const t = Date.now();
    workflow = spawnService('@seatlock/workflow', WORKFLOW_ENV);
    await waitFor(
      async () => {
        const wr = (await health(WORKFLOW_PORT))?.['waitingRoom'] as { readyPartitions?: number[] } | undefined;
        return wr?.readyPartitions?.length === DEV_PARTITION_COUNT ? true : undefined;
      },
      150_000,
      'workflow waiting-room partitions ready',
    );
    console.info(`[waiting-room e2e] workflow ready in ${Date.now() - t}ms`);
  }

  async function stop(proc: ChildProcess | undefined, port: number, what: string): Promise<void> {
    await killGroup(proc);
    await waitFor(async () => ((await health(port)) === undefined ? true : undefined), 30_000, `${what} down`);
  }

  let portsWereFree = false;

  beforeAll(async () => {
    for (const port of [PROJECTOR_PORT, WORKFLOW_PORT]) {
      expect(await health(port), `port ${port} already serving -- stop that service`).toBeUndefined();
    }
    portsWereFree = true;
    // Same partition count everywhere: the saga consumer co-partitions its two input topics.
    for (const topic of ALL_TOPICS) await createTopic(brokers(), topic, DEV_PARTITION_COUNT);
    await producer.connect();
    projector = spawnService('@seatlock/projector', PROJECTOR_ENV);
    await waitFor(() => health(PROJECTOR_PORT), 150_000, 'projector health');
    await startWorkflow();
  }, 600_000);

  afterAll(async () => {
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
    await step(() => producer.disconnect());
    await step(async () => {
      const keys = await redis.keys(`wr:*${RUN_ID}-*`);
      if (keys.length > 0) await redis.del(...keys);
    });
    await step(() => redis.disconnect());
    await step(async () => {
      const cleanup = new WorkQueue({ prefix: PREFIX });
      await cleanup.connect(ALL_QUEUES);
      await cleanup.destroyTopologyAndClose();
    });
    for (const purpose of [HOLDS_PURPOSE, SAGA_PURPOSE, WR_PURPOSE]) {
      await step(() => deleteConsumerGroup(brokers(), consumerGroup('workflow', purpose)));
    }
    await step(() => deleteConsumerGroup(brokers(), consumerGroup('projector', PROJECTOR_WR_PURPOSE)));
    for (const topic of ALL_TOPICS) await step(() => deleteTopic(brokers(), topic));
    if (portsWereFree) {
      for (const port of [PROJECTOR_PORT, WORKFLOW_PORT]) {
        await step(async () => {
          if ((await health(port)) !== undefined) throw new Error(`port ${port} still serving after cleanup`);
        });
      }
    }
    if (errors.length > 0) throw new AggregateError(errors, `waiting-room e2e cleanup: ${errors.length} step(s) failed`);
  }, 120_000);

  it('50 sequential joins -> admitted in exact join order, ADMITTED never above capacity', async () => {
    const performanceId = perf('fifo');
    const ids = ticketIds(50);
    const t = Date.now();
    await join(performanceId, ids);
    const joinedMs = Date.now() - t;
    await leaveWhenAdmitted(performanceId, ids);
    const f = await waitFacts(performanceId, (x) => admitted(x).length === ids.length, 'all 50 admitted');
    console.info(`[waiting-room e2e] 50 joins sent in ${joinedMs}ms; all 50 admitted (with leaves) ${Date.now() - t}ms after the first join`);

    expect(f.flatMap((e) => (e.type === 'QueueJoined' ? [[e.ticketId, e.seq]] : []))).toEqual(ids.map((id, i) => [id, i + 1]));
    expect(admitted(f).map((e) => e.ticketId)).toEqual(ids);
    expect(maxAdmittedEver(f, performanceId)).toBeLessThanOrEqual(CAPACITY);
    expect(maxAdmittedEver(f, performanceId)).toBe(CAPACITY); // backpressure actually engaged
  }, 120_000);

  it('admission expiry: capacity 5, 7 joiners, no leaves -> 6 and 7 admitted only after an AdmissionExpired', async () => {
    const performanceId = perf('expiry');
    const ids = ticketIds(7);
    await join(performanceId, ids);
    const f = await waitFacts(performanceId, (x) => admitted(x).length === ids.length, 'all 7 admitted');

    expect(admitted(f).map((e) => e.ticketId)).toEqual(ids);
    const firstExpiry = f.findIndex((e) => e.type === 'AdmissionExpired');
    expect(firstExpiry).toBeGreaterThanOrEqual(0);
    for (const late of ['t06', 't07']) {
      expect(f.findIndex((e) => e.type === 'TicketAdmitted' && e.ticketId === late)).toBeGreaterThan(firstExpiry);
    }
    // The first five were admitted before any slot was freed.
    expect(f.slice(0, firstExpiry).filter((e) => e.type === 'TicketAdmitted').map((e) => e.ticketId)).toEqual(ids.slice(0, 5));
    expect(maxAdmittedEver(f, performanceId)).toBeLessThanOrEqual(CAPACITY);
  }, 120_000);

  it('workflow SIGKILLed mid-queue -> restart restores the queue: nothing admitted twice, FIFO kept, joins resume at the next seq', async () => {
    const performanceId = perf('restart');
    const before = ticketIds(12);
    await join(performanceId, before);
    await waitFacts(performanceId, (x) => countStatus(x, performanceId, 'ADMITTED') > 0 && countStatus(x, performanceId, 'WAITING') > 0, 'some admitted, some waiting');
    await stop(workflow, WORKFLOW_PORT, 'workflow');
    const pre = await facts(performanceId); // frozen: the killed host was the only writer
    expect(countStatus(pre, performanceId, 'ADMITTED')).toBeGreaterThan(0);
    expect(countStatus(pre, performanceId, 'WAITING')).toBeGreaterThan(0);

    // Sent while the host is down: queued in the commands topic. t01 again must be a no-op after restore.
    const during = ticketIds(3, 13);
    await join(performanceId, [...during, 't01']);
    const t = Date.now();
    await startWorkflow();
    console.info(`[waiting-room e2e] workflow restart -> ready in ${Date.now() - t}ms`);
    const all = [...before, ...during];
    await leaveWhenAdmitted(performanceId, all);
    const post = await waitFacts(performanceId, (x) => admitted(x).length === all.length, 'all 15 admitted after restart');

    expect(post.slice(0, pre.length)).toEqual(pre);
    expect(post.flatMap((e) => (e.type === 'QueueJoined' ? [[e.ticketId, e.seq]] : []))).toEqual(all.map((id, i) => [id, i + 1]));
    expect(admitted(post).map((e) => e.ticketId)).toEqual(all); // each exactly once, in join order
    expect(maxAdmittedEver(post, performanceId)).toBeLessThanOrEqual(CAPACITY);
  }, 300_000);

  it('frozen queue: read model answers like GET (position, admittedUntilMs), then rebuilds from zero identically', async () => {
    const performanceId = perf('rebuild');
    const ids = ticketIds(10);
    await join(performanceId, ids);
    await waitFacts(performanceId, (x) => countStatus(x, performanceId, 'ADMITTED') > 0 && countStatus(x, performanceId, 'WAITING') > 0, 'some admitted, some waiting');
    // Freeze: with the host down no fact (tick, expiry) can change the queue under the checks below.
    await stop(workflow, WORKFLOW_PORT, 'workflow');
    workflow = undefined;
    const f = await facts(performanceId);
    const expected = expectedReadModel(f, performanceId);
    await waitFor(async () => (isDeepStrictEqual(await dumpReadModel([performanceId]), expected) ? true : undefined), 30_000, 'read model == folded facts');
    const dump = await dumpReadModel([performanceId]);
    expect(dump).toEqual(expected);

    // GET-equivalent: ADMITTED -> hash admittedUntilMs == the fact's; WAITING -> ZRANK+1 == position by seq.
    const state = tickets(f, performanceId);
    const admittedNow = Object.keys(state).filter((id) => state[id]?.status === 'ADMITTED');
    const waitingBySeq = Object.keys(state).filter((id) => state[id]?.status === 'WAITING').sort((a, b) => (state[a]?.seq ?? 0) - (state[b]?.seq ?? 0));
    expect(admittedNow.length).toBeGreaterThan(0);
    expect(waitingBySeq.length).toBeGreaterThan(0);
    for (const id of admittedNow) {
      const hash = await redis.hgetall(waitingRoomTicketKey(performanceId, id));
      expect(hash['status']).toBe('ADMITTED');
      expect(Number(hash['admittedUntilMs'])).toBe(admitted(f).find((e) => e.ticketId === id)?.admittedUntilMs);
    }
    for (const [i, id] of waitingBySeq.entries()) {
      expect(await redis.hget(waitingRoomTicketKey(performanceId, id), 'status')).toBe('WAITING');
      expect(((await redis.zrank(waitingRoomQueueKey(performanceId), id)) ?? -1) + 1).toBe(i + 1);
    }

    // Rebuild: snapshot every run performance, drop the (run-scoped) group and the keys, replay from zero.
    const perfs = ['fifo', 'expiry', 'restart', 'rebuild'].map(perf);
    // Earlier scenarios' performances may still have ADMITTED/WAITING tickets frozen by the kill; let the
    // projector finish every fact first so the snapshot is the complete projection of the log.
    await waitFor(async () => {
      for (const p of perfs) {
        if (!isDeepStrictEqual(await dumpReadModel([p]), expectedReadModel(await facts(p), p))) return undefined;
      }
      return true;
    }, 30_000, 'every run performance projected');
    const snapshot = await dumpReadModel(perfs);
    await stop(projector, PROJECTOR_PORT, 'projector');
    await deleteConsumerGroup(brokers(), consumerGroup('projector', PROJECTOR_WR_PURPOSE));
    const keys = Object.keys(snapshot);
    await redis.del(...keys);
    expect(await redis.exists(...keys)).toBe(0);
    const t = Date.now();
    projector = spawnService('@seatlock/projector', PROJECTOR_ENV);
    await waitFor(async () => (isDeepStrictEqual(await dumpReadModel(perfs), snapshot) ? true : undefined), 120_000, 'rebuilt read model == snapshot');
    console.info(`[waiting-room e2e] projection rebuilt (${keys.length} keys) in ${Date.now() - t}ms incl. projector start`);
    expect(await dumpReadModel(perfs)).toEqual(snapshot);
  }, 300_000);
});
