import type { Channel } from 'amqplib';
import {
  type Control,
  type Role,
  connect,
  onControl,
  pingQueue,
  publishOut,
  sleep,
} from './shared.js';
import { AnomalyDetector, GX, GY, SHARDS, type Ping, isPing, percentile, zoneOf } from './logic.js';

const SLOW_MS = 8; // per message per shard: ~500/s total across 4 shards

/** One consumer per shard queue keeps per-vehicle order; `handle` runs before the ack. */
async function consumeShards(ch: Channel, role: Role, handle: (p: Ping) => Promise<void> | void): Promise<void> {
  await ch.prefetch(100); // per consumer
  for (let s = 0; s < SHARDS; s++) {
    // amqplib delivers without waiting for an async handler: chain them so a shard is strictly serial.
    let chain: Promise<void> = Promise.resolve();
    await ch.consume(pingQueue(role, s), (m) => {
      if (!m) return;
      chain = chain.then(async () => {
        try {
          const p: unknown = JSON.parse(m.content.toString());
          if (!isPing(p)) throw new Error('not a ping');
          await handle(p);
          ch.ack(m);
        } catch (e) {
          console.error(`[${role}] handler failed, nacking without requeue`, e);
          ch.nack(m, false, false); // poison message: drop rather than loop forever
        }
      });
    });
  }
}

export async function runAggregator(): Promise<void> {
  const { ch } = await connect();
  const state = new Map<number, Ping>(); // latest ping per vehicle
  let lat: number[] = [];
  let count = 0;
  await consumeShards(ch, 'aggregator', (p) => {
    const now = Date.now();
    lat.push(now - p.ts);
    count++;
    const prev = state.get(p.i);
    if (!prev || prev.ts <= p.ts) state.set(p.i, p);
  });
  console.log('[aggregator] consuming');
  let last = Date.now();
  setInterval(() => {
    const now = Date.now();
    const zones = new Array<number>(GX * GY).fill(0);
    for (const p of state.values()) {
      const z = zoneOf(p.x, p.y);
      zones[z] = (zones[z] ?? 0) + 1;
    }
    const sorted = lat.sort((a, b) => a - b);
    publishOut(ch, {
      k: 'agg',
      perSec: Math.round((count * 1000) / (now - last)),
      p50: percentile(sorted, 0.5),
      p99: percentile(sorted, 0.99),
      zones,
    });
    lat = [];
    count = 0;
    last = now;
  }, 1000).unref();
}

export async function runAnomaly(): Promise<void> {
  const { ch } = await connect();
  const detector = new AnomalyDetector();
  let slow = false;
  let count = 0;
  await onControl(ch, (c: Control) => {
    if (c.slow !== undefined) slow = c.slow;
  });
  await consumeShards(ch, 'anomaly', async (p) => {
    if (slow) await sleep(SLOW_MS);
    count++;
    for (const a of detector.observe(p)) publishOut(ch, { k: 'alert', ...a });
  });
  console.log('[anomaly] consuming');
  let last = Date.now();
  setInterval(() => {
    const now = Date.now();
    publishOut(ch, { k: 'rate', role: 'anomaly', perSec: Math.round((count * 1000) / (now - last)) });
    count = 0;
    last = now;
  }, 1000).unref();
}
