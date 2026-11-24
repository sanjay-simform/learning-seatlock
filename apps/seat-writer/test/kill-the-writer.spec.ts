// Proves event-sourcing.md's single-writer lifecycle survives a real crash: no
// lost command, no oversell. Spawns the actual seat-writer binary (not an
// in-process mock) against live Compose infra.
//
// Spawn/kill pattern from apps/projector/test/independent-projections.integration.spec.ts
// (see .claude/rules/testing.md "Spawning a real service inside a test"), duplicated
// on purpose: Nx tags forbid importing another app's test directory. Before this
// pattern, the spec signalled only the `pnpm` wrapper, so the "killed" writer kept
// serving and the test passed only when some other writer was already warm.

import { ChildProcess, spawn } from 'node:child_process';
import { openSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  KafkaProducer,
  COMMANDS_TOPIC,
  DEV_PARTITION_COUNT,
  createTopic,
  deleteTopic,
  consumerGroup,
  getConsumerLag,
  replayPartitionToEnd,
  unpackEnvelope,
  packEnvelope,
} from '@seatlock/messaging';
import { HoldSeatsSchema, SeedPerformanceSchema } from '@seatlock/contracts';
import { create } from '@bufbuild/protobuf';
import { decodeEvent, encodeEvent, encodeIdempotencyKeys, encodePartitionSnapshot } from '@seatlock/seat-map-codec';
// Test-only, read-only group introspection (same exception as libs/messaging's ensure-topics spec).
import { Kafka, logLevel } from 'kafkajs';
import { brokers, runTopics, testRunId } from './test-helpers.js';

// Private events + snapshots topics for the writer under test (test-helpers.ts says why). snapshot-store reads
// its topic from the env at import time, so set it first and import dynamically.
const topics = runTopics();
process.env['SEAT_WRITER_SNAPSHOTS_TOPIC'] = topics.snapshots;
const { readSnapshot } = await import('../src/app/snapshot-store.js');

const PARTITION = 0;
const PORT = 3004;
// Measured: first partition READY ~8s cold, ~6s after a SIGKILL (the dead member's
// 6s session timeout elapses while the new writer boots). 30s is ~3.5x that, and
// still fails loudly if the session timeout regresses to librdkafka's 45s default.
const READY_TIMEOUT_MS = 30_000;
const REPO_ROOT = path.resolve(fileURLToPath(new URL('.', import.meta.url)), '../../..');
// The nx binary directly, not `pnpm nx` -- pnpm is not a reliable process-tree root.
const NX_BIN = path.join(REPO_ROOT, 'node_modules/.bin/nx');

function spawnWriter(): ChildProcess {
  // Nx's recursive-task-invocation guard refuses a nested serve if NX_* leaks through.
  const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('NX_')));
  return spawn(NX_BIN, ['run', '@seatlock/seat-writer:serve'], {
    cwd: REPO_ROOT,
    env: { ...env, KAFKA_BROKERS: brokers(), SEAT_WRITER_EVENTS_TOPIC: topics.events, SEAT_WRITER_SNAPSHOTS_TOPIC: topics.snapshots },
    stdio: process.env['WRITER_LOG'] ? ['ignore', openSync(process.env['WRITER_LOG'], 'a'), openSync(process.env['WRITER_LOG'], 'a')] : 'ignore',
    detached: true, // own process group: nx's serve executor spawns a nested worker
  });
}

/** Signal the whole process group (SIGKILL by default) and wait for the top-level process to exit. */
function killGroup(proc: ChildProcess | undefined, signal: NodeJS.Signals = 'SIGKILL'): Promise<void> {
  return new Promise((resolve) => {
    if (!proc?.pid || proc.exitCode !== null || proc.signalCode !== null) {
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

function portFree(port: number): Promise<boolean> {
  return new Promise((resolve) => {
    const srv = createServer();
    srv.once('error', () => resolve(false));
    srv.listen(port, () => srv.close(() => resolve(true)));
  });
}

async function waitFor<T>(fn: () => Promise<T | undefined>, timeoutMs: number, what: string): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v !== undefined) return v;
    if (Date.now() > deadline) throw new Error(`timed out after ${timeoutMs}ms waiting for ${what}`);
    await new Promise((r) => setTimeout(r, 250));
  }
}

async function readyPartitions(): Promise<number[] | undefined> {
  try {
    const res = await fetch(`http://localhost:${PORT}/health`, { signal: AbortSignal.timeout(1_000) });
    if (!res.ok) return undefined;
    const body = (await res.json()) as { readyPartitions?: unknown };
    return Array.isArray(body.readyPartitions) ? body.readyPartitions.filter((p): p is number => typeof p === 'number') : undefined;
  } catch {
    return undefined; // not up yet, or event loop busy restoring
  }
}

const waitForReady = () =>
  waitFor(async () => ((await readyPartitions())?.includes(PARTITION) ? true : undefined), READY_TIMEOUT_MS, `partition ${PARTITION} READY`);

describe('kill-the-writer mid-flight recovery', () => {
  let writer: ChildProcess | undefined;

  beforeAll(async () => {
    await createTopic(brokers(), topics.events, DEV_PARTITION_COUNT);
    await createTopic(brokers(), topics.snapshots, DEV_PARTITION_COUNT);
  });

  afterAll(async () => {
    await killGroup(writer);
    await deleteTopic(brokers(), topics.events);
    await deleteTopic(brokers(), topics.snapshots);
  });

  it('no lost command, no oversell across a real restart', async () => {
    // Fail loudly rather than silently testing someone else's (warm) writer.
    expect(await portFree(PORT), `port ${PORT} is busy: stop the running seat-writer first`).toBe(true);

    const performanceId = `${testRunId()}-kill`;
    const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
    await producer.connect();

    const meta = { correlationId: 'c', causationId: 'c' };
    const seed = packEnvelope(
      SeedPerformanceSchema,
      create(SeedPerformanceSchema, {
        performanceId,
        seats: [{ seatId: 'A-1', section: 'orchestra', priceTierId: 'tier-standard' }],
        requestedAtMs: BigInt(Date.now()),
      }),
      meta,
    );
    await producer.send(COMMANDS_TOPIC, performanceId, seed, PARTITION);

    writer = spawnWriter();
    await waitForReady(); // so the kill below really lands mid-burst on a serving writer

    const holdIds = Array.from({ length: 20 }, () => randomUUID());
    const sends = holdIds.map((holdId) =>
      producer.send(
        COMMANDS_TOPIC,
        performanceId,
        packEnvelope(
          HoldSeatsSchema,
          create(HoldSeatsSchema, {
            performanceId,
            seatIds: ['A-1'],
            holdId,
            idempotencyKey: holdId,
            requestedAtMs: BigInt(Date.now()),
          }),
          meta,
        ),
        PARTITION,
      ),
    );

    // Kill mid-burst, before every send necessarily lands or is processed. This 20ms is
    // the kill point inside the burst, not a wait for an effect.
    await new Promise((r) => setTimeout(r, 20));
    await killGroup(writer);
    await Promise.allSettled(sends);
    // The nested worker can outlive the nx process's exit event.
    await waitFor(async () => ((await portFree(PORT)) ? true : undefined), 15_000, `port ${PORT} to be released`);

    // Restart: port was free, so whoever answers /health now is the new writer.
    writer = spawnWriter();
    await waitForReady();

    // Drain: the writer commits a command only after appending its event, so once the
    // commands group has no lag on this partition every outcome is in events.v1.
    const outcomes = new Map<string, string>(); // holdId -> event type
    let nextOffset = 0;
    const commandsGroup = consumerGroup('seat-writer', 'commands');
    await waitFor(
      async () => {
        const lag = await getConsumerLag({ brokers: brokers(), groupId: commandsGroup, topic: COMMANDS_TOPIC });
        if (lag.partitions.find((p) => p.partition === PARTITION)?.lag !== 0) return undefined;
        await replayPartitionToEnd({
          brokers: brokers(),
          topic: topics.events,
          partition: PARTITION,
          fromOffset: nextOffset,
          onMessage: (message) => {
            nextOffset = message.offset + 1;
            if (!message.value) return;
            const event = decodeEvent(unpackEnvelope(message.value));
            if (event?.performanceId !== performanceId) return;
            if (event.type === 'SeatsHeld' || event.type === 'SeatsHeldRejected') outcomes.set(event.holdId, event.type);
          },
        });
        return holdIds.every((id) => outcomes.has(id)) ? true : undefined;
      },
      60_000,
      'an outcome for every hold',
    );

    await producer.disconnect();

    const held = holdIds.filter((id) => outcomes.get(id) === 'SeatsHeld');
    const missing = holdIds.filter((id) => !outcomes.has(id));

    expect(held.length).toBe(1); // no oversell
    expect(missing).toEqual([]); // no lost command
  }, 240_000);

  // Gap D (Phase 4 item D, widened by Phase 9's coalesced commits): a SIGKILLed writer writes no revoke
  // snapshot, and restore used to rebuild state from events.v1 but NOT the idempotency keys. A command
  // redelivered after the crash (or a client retry with the same key) then re-ran against state that
  // already held the seat and answered SEAT_NOT_AVAILABLE to the buyer who owns it.
  it('a handled hold is still deduplicated after a SIGKILL restart (keys rebuilt from events.v1)', async () => {
    await killGroup(writer); // the writer left running by the previous test
    await waitFor(async () => ((await portFree(PORT)) ? true : undefined), 15_000, `port ${PORT} to be released`);

    const performanceId = `${testRunId()}-dedupe`;
    const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
    await producer.connect();
    const meta = { correlationId: 'c', causationId: 'c' };
    const sendHold = (holdId: string) =>
      producer.send(
        COMMANDS_TOPIC,
        performanceId,
        packEnvelope(
          HoldSeatsSchema,
          create(HoldSeatsSchema, { performanceId, seatIds: ['A-1'], holdId, idempotencyKey: holdId, requestedAtMs: BigInt(Date.now()) }),
          meta,
        ),
        PARTITION,
      );
    const outcomes = async () => {
      const seen: { type: string; holdId: string }[] = [];
      await replayPartitionToEnd({
        brokers: brokers(),
        topic: topics.events,
        partition: PARTITION,
        fromOffset: 0,
        onMessage: (message) => {
          if (!message.value) return;
          const event = decodeEvent(unpackEnvelope(message.value));
          if (event?.performanceId !== performanceId) return;
          if (event.type === 'SeatsHeld' || event.type === 'SeatsHeldRejected') seen.push({ type: event.type, holdId: event.holdId });
        },
      });
      return seen;
    };

    await producer.send(
      COMMANDS_TOPIC,
      performanceId,
      packEnvelope(
        SeedPerformanceSchema,
        create(SeedPerformanceSchema, {
          performanceId,
          seats: [{ seatId: 'A-1', section: 'orchestra', priceTierId: 'tier-standard' }],
          requestedAtMs: BigInt(Date.now()),
        }),
        meta,
      ),
      PARTITION,
    );
    writer = spawnWriter();
    await waitForReady();
    const h1 = randomUUID();
    await sendHold(h1);
    await waitFor(async () => ((await outcomes()).some((o) => o.holdId === h1) ? true : undefined), 120_000, 'h1 outcome'); // writer assigns only after ALL partitions restored (tens of seconds on a dev-sized log)

    await killGroup(writer); // SIGKILL: no revoke snapshot, the in-memory idempotency cache is gone
    await waitFor(async () => ((await portFree(PORT)) ? true : undefined), 15_000, `port ${PORT} to be released`);
    writer = spawnWriter();
    await waitForReady();

    await sendHold(h1); // same key again: crash-redelivery / client retry
    const h2 = randomUUID();
    await sendHold(h2); // marker: the partition is serial, so once h2 has an outcome the duplicate h1 has been handled
    await waitFor(async () => ((await outcomes()).some((o) => o.holdId === h2) ? true : undefined), 120_000, 'h2 outcome');
    await producer.disconnect();

    const seen = await outcomes();
    expect(seen.filter((o) => o.holdId === h1)).toEqual([{ type: 'SeatsHeld', holdId: h1 }]); // exactly one outcome, not a rejection
    expect(seen.filter((o) => o.holdId === h2)).toEqual([{ type: 'SeatsHeldRejected', holdId: h2 }]); // seat is taken
  }, 240_000);

  // The mid-snapshot crash gap: a snapshot is several rows produced one after another, so a crash leaves some
  // performances rewritten at the newer offset N and the others (and the completion marker, the idempotency row,
  // which goes last) at the older one. Restoring from the max row offset replayed from N+1 and a performance whose
  // row was not rewritten silently lost the events in between: its held seat looked free and could be resold.
  it('restores exactly from an unfinished snapshot (no lost events, none applied twice)', async () => {
    await killGroup(writer);
    await waitFor(async () => ((await portFree(PORT)) ? true : undefined), 15_000, `port ${PORT} to be released`);

    const run = testRunId();
    const X = `${run}-snapx`;
    const Y = `${run}-snapy`;
    const producer = new KafkaProducer({ 'bootstrap.servers': brokers() });
    await producer.connect();
    const meta = { correlationId: 'c', causationId: 'c' };
    const seats = ['A-1', 'A-2'].map((seatId) => ({ seatId, section: 'orchestra', priceTierId: 'tier-standard' }));
    const emit = (event: Parameters<typeof encodeEvent>[0], key: string) =>
      producer.send(topics.events, key, encodeEvent(event, meta), PARTITION);
    const row = (performanceId: string, held: boolean, offset: number) =>
      producer.send(
        topics.snapshots,
        `${performanceId}:${PARTITION}`,
        encodePartitionSnapshot(
          {
            performanceId,
            offset,
            seats: {
              'A-1': { status: held ? 'HELD' : 'AVAILABLE', section: 'orchestra', priceTierId: 'tier-standard', ...(held ? { holdId: `h-${performanceId}` } : {}) },
              'A-2': { status: 'AVAILABLE', section: 'orchestra', priceTierId: 'tier-standard' },
            },
          },
          meta,
        ),
        PARTITION,
      );

    // events.v1: both performances seeded, then A-1 held in each
    await emit({ type: 'PerformanceSeeded', performanceId: X, seats }, X);
    const seededY = await emit({ type: 'PerformanceSeeded', performanceId: Y, seats }, Y);
    await emit({ type: 'SeatsHeld', performanceId: X, seatIds: ['A-1'], holdId: `h-${X}`, heldAtMs: Date.now() }, X);
    const heldY = await emit({ type: 'SeatsHeld', performanceId: Y, seatIds: ['A-1'], holdId: `h-${Y}`, heldAtMs: Date.now() }, Y);

    // snapshots.v1: a COMPLETE snapshot at the seeds (rows + marker), then an UNFINISHED one at the last event:
    // only Y was rewritten (A-1 held), X was not, and no marker followed
    await row(X, false, seededY);
    await row(Y, false, seededY);
    await producer.send(topics.snapshots, `idempotency:${PARTITION}`, encodeIdempotencyKeys({ partition: PARTITION, keys: [], offset: seededY }, meta), PARTITION);
    await row(Y, true, heldY);

    writer = spawnWriter();
    await waitForReady();

    // Every attempt to take a seat that is held must be refused, a free one accepted.
    const attempts = [
      { performanceId: X, seatId: 'A-1', holdId: randomUUID() }, // held only by an event the unfinished snapshot never covered
      { performanceId: Y, seatId: 'A-1', holdId: randomUUID() }, // held in the unfinished snapshot's row AND replayed
      { performanceId: X, seatId: 'A-2', holdId: randomUUID() }, // free
    ];
    for (const a of attempts) {
      await producer.send(
        COMMANDS_TOPIC,
        a.performanceId,
        packEnvelope(
          HoldSeatsSchema,
          create(HoldSeatsSchema, { performanceId: a.performanceId, seatIds: [a.seatId], holdId: a.holdId, idempotencyKey: a.holdId, requestedAtMs: BigInt(Date.now()) }),
          meta,
        ),
        PARTITION,
      );
    }
    const outcome = new Map<string, string>();
    await waitFor(
      async () => {
        await replayPartitionToEnd({
          brokers: brokers(),
          topic: topics.events,
          partition: PARTITION,
          fromOffset: 0,
          onMessage: (message) => {
            if (!message.value) return;
            const event = decodeEvent(unpackEnvelope(message.value));
            if (event && (event.type === 'SeatsHeld' || event.type === 'SeatsHeldRejected')) outcome.set(event.holdId, event.type);
          },
        });
        return attempts.every((a) => outcome.has(a.holdId)) ? true : undefined;
      },
      120_000,
      'an outcome for each attempt',
    );
    await producer.disconnect();

    expect(outcome.get(attempts[0]?.holdId ?? '')).toBe('SeatsHeldRejected'); // pre-fix: SeatsHeld (oversold)
    expect(outcome.get(attempts[1]?.holdId ?? '')).toBe('SeatsHeldRejected');
    expect(outcome.get(attempts[2]?.holdId ?? '')).toBe('SeatsHeld');
  }, 240_000);

  it('SIGTERM leaves the group at once and writes the revoke-time snapshot', async () => {
    // Runs after the restart above: this writer replayed and processed partition 0's
    // events, so its revoke has a snapshot to write.
    expect((await readyPartitions())?.includes(PARTITION), 'writer from the previous test must be serving').toBe(true);

    await killGroup(writer, 'SIGTERM');

    // A graceful LeaveGroup empties the group immediately; a member that just died
    // would linger for the 6s session timeout, so 3s tells the two apart.
    const admin = new Kafka({ clientId: 'kill-the-writer-spec', brokers: [brokers()], logLevel: logLevel.NOTHING }).admin();
    await admin.connect();
    try {
      const commandsGroup = consumerGroup('seat-writer', 'commands');
      await waitFor(
        async () => {
          const { groups } = await admin.describeGroups([commandsGroup]);
          return groups[0]?.members.length === 0 ? true : undefined;
        },
        3_000,
        `${commandsGroup} to have no members after SIGTERM`,
      );
    } finally {
      await admin.disconnect();
    }

    // The revoke-time snapshot covers every event this writer appended or replayed.
    const lag = await getConsumerLag({ brokers: brokers(), groupId: consumerGroup('seat-writer', 'commands'), topic: topics.events });
    const eventsEnd = lag.partitions.find((p) => p.partition === PARTITION)?.highWaterMarkOffset;
    expect((await readSnapshot(brokers(), PARTITION)).offset).toBe((eventsEnd ?? 0) - 1);
  }, 60_000);
});
