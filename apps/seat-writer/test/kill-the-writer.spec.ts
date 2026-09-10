// Proves event-sourcing.md's single-writer lifecycle survives a real crash: no
// lost command, no oversell. Spawns the actual seat-writer binary (not an
// in-process mock) against live Compose infra.

import { ChildProcess, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { afterAll, describe, expect, it } from 'vitest';
import { seatKey } from '@seatlock/domain';
import { KafkaProducer, COMMANDS_TOPIC, EVENTS_TOPIC, replayPartitionToEnd, unpackEnvelope, packEnvelope } from '@seatlock/messaging';
import { HoldSeatsSchema, SeedPerformanceSchema } from '@seatlock/contracts';
import { create } from '@bufbuild/protobuf';
import { decodeEvent } from '@seatlock/seat-map-codec';
import { brokers, testRunId } from './test-helpers.js';

const PARTITION = 0;

function spawnWriter(): ChildProcess {
  return spawn('pnpm', ['nx', 'serve', '@seatlock/seat-writer'], {
    stdio: 'ignore',
    env: { ...process.env, KAFKA_BROKERS: brokers() },
  });
}

async function waitForHealth(): Promise<void> {
  for (let i = 0; i < 100; i++) {
    try {
      const res = await fetch('http://localhost:3004/health');
      if (res.ok) return;
    } catch {
      // not up yet
    }
    await new Promise((r) => setTimeout(r, 200));
  }
  throw new Error('seat-writer did not become healthy in time');
}

describe('kill-the-writer mid-flight recovery', () => {
  let writer: ChildProcess | undefined;

  afterAll(() => {
    writer?.kill('SIGKILL');
  });

  it('no lost command, no oversell across a real restart', async () => {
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
    await waitForHealth();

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

    // Kill mid-burst, before every send necessarily lands or is processed.
    await new Promise((r) => setTimeout(r, 20));
    writer.kill('SIGKILL');
    await Promise.allSettled(sends);

    // Restart and let it fully restore + drain the backlog.
    writer = spawnWriter();
    await waitForHealth();
    await new Promise((r) => setTimeout(r, 3_000)); // let the backlog drain

    const outcomes = new Map<string, string>(); // holdId -> event type
    await replayPartitionToEnd({
      brokers: brokers(),
      topic: EVENTS_TOPIC,
      partition: PARTITION,
      fromOffset: 0,
      onMessage: (message) => {
        if (!message.value) return;
        const event = decodeEvent(unpackEnvelope(message.value));
        if (event?.type === 'SeatsHeld' && event.performanceId === performanceId) outcomes.set(event.holdId, event.type);
        if (event?.type === 'SeatsHeldRejected' && event.performanceId === performanceId) outcomes.set(event.holdId, event.type);
      },
    });

    await producer.disconnect();

    const held = holdIds.filter((id) => outcomes.get(id) === 'SeatsHeld');
    const missing = holdIds.filter((id) => !outcomes.has(id));

    expect(held.length).toBe(1); // no oversell
    expect(missing.length).toBe(0); // no lost command
    void seatKey; // kept for readability of the composite-key convention in comments above
  }, 30_000);
});
