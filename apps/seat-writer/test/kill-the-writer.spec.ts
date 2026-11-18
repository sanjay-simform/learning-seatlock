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
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:net';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, describe, expect, it } from 'vitest';
import {
  KafkaProducer,
  COMMANDS_TOPIC,
  EVENTS_TOPIC,
  consumerGroup,
  getConsumerLag,
  replayPartitionToEnd,
  unpackEnvelope,
  packEnvelope,
} from '@seatlock/messaging';
import { HoldSeatsSchema, SeedPerformanceSchema } from '@seatlock/contracts';
import { create } from '@bufbuild/protobuf';
import { decodeEvent } from '@seatlock/seat-map-codec';
// Test-only, read-only group introspection (same exception as libs/messaging's ensure-topics spec).
import { Kafka, logLevel } from 'kafkajs';
import { readSnapshot } from '../src/app/snapshot-store.js';
import { brokers, testRunId } from './test-helpers.js';

const PARTITION = 0;
const PORT = 3004;
// Measured: partition 0 READY ~11-12s cold, ~9s after a SIGKILL (the dead member's
// 6s session timeout elapses while the new writer boots). 30s is ~2.5x that, and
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
    env: { ...env, KAFKA_BROKERS: brokers() },
    stdio: 'ignore',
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

  afterAll(async () => {
    await killGroup(writer);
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
          topic: EVENTS_TOPIC,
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
    const lag = await getConsumerLag({ brokers: brokers(), groupId: consumerGroup('seat-writer', 'commands'), topic: EVENTS_TOPIC });
    const eventsEnd = lag.partitions.find((p) => p.partition === PARTITION)?.highWaterMarkOffset;
    expect((await readSnapshot(brokers(), PARTITION)).offset).toBe((eventsEnd ?? 0) - 1);
  }, 60_000);
});
