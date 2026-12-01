import amqp, { type Channel, type ChannelModel, type ConfirmChannel } from 'amqplib';
import { type Control, SHARDS, parseControl } from './logic.js';

// Everything is prefixed so it never touches seatlock's queues on the shared dev broker.
const P = process.env['STREAM_LAB_PREFIX'] ?? 'stream-lab'; // test-only: isolates parallel runs on one broker
export const EX_PINGS = `${P}.pings`; // direct, routing key s<shard> (vehicle index % SHARDS keeps per-vehicle order)
export const EX_CONTROL = `${P}.control`; // fanout: UI -> sim + consumers
export const Q_OUT = `${P}.out`; // consumer results -> UI process
export const ROLES = ['aggregator', 'anomaly', 'ui-feed'] as const;
export type Role = (typeof ROLES)[number];
export const MAX_QUEUE_LEN = 500_000; // per shard queue
export const pingQueue = (role: Role, shard: number): string => `${P}.${role}.s${shard}`;

export const amqpUrl = (): string => process.env['RABBITMQ_URL'] ?? 'amqp://seatlock:seatlock@localhost:5672';

export type { Control };

/** Results published by roles for the UI process. */
export type OutMsg =
  | { k: 'pub'; perSec: number }
  | { k: 'agg'; perSec: number; p50: number; p99: number; zones: number[] }
  | { k: 'rate'; role: Role; perSec: number }
  | { k: 'alert'; kind: 'speeding' | 'stopped'; i: number; v: number; at: number };

export async function connect(): Promise<{ conn: ChannelModel; ch: Channel; confirm: ConfirmChannel }> {
  const conn = await amqp.connect(amqpUrl());
  conn.on('error', (e: Error) => fatal('connection error', e));
  conn.on('close', () => fatal('connection closed'));
  const ch = await conn.createChannel();
  const confirm = await conn.createConfirmChannel();
  await topology(ch);
  return { conn, ch, confirm };
}

export function fatal(msg: string, e?: unknown): never {
  console.error(`[stream-lab] fatal: ${msg}`, e ?? '');
  process.exit(1);
}

/** Idempotent; every role calls it so start order does not matter. */
export async function topology(ch: Channel): Promise<void> {
  await ch.assertExchange(EX_PINGS, 'direct', { durable: true });
  await ch.assertExchange(EX_CONTROL, 'fanout', { durable: false });
  for (const role of ROLES) {
    for (let s = 0; s < SHARDS; s++) {
      const q = pingQueue(role, s);
      await ch.assertQueue(q, {
        durable: true,
        // Bounded: a dead or slow consumer must not grow the shared broker without limit (drop-head loses the oldest).
        arguments: { 'x-queue-type': 'quorum', 'x-max-length': MAX_QUEUE_LEN, 'x-overflow': 'drop-head' },
      });
      await ch.bindQueue(q, EX_PINGS, `s${s}`);
    }
  }
  // Results are disposable: capped so a missing UI process cannot grow the broker.
  await ch.assertQueue(Q_OUT, { durable: false, arguments: { 'x-message-ttl': 10_000, 'x-max-length': 10_000 } });
}

export const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

export function publishOut(ch: ConfirmChannel | Channel, m: OutMsg): void {
  ch.sendToQueue(Q_OUT, Buffer.from(JSON.stringify(m)));
}

/** Private queue bound to the control fanout; calls `on` for every control message. */
export async function onControl(ch: Channel, on: (c: Control) => void): Promise<void> {
  const { queue } = await ch.assertQueue('', { exclusive: true, autoDelete: true });
  await ch.bindQueue(queue, EX_CONTROL, '');
  await ch.consume(
    queue,
    (m) => {
      if (!m) return;
      try {
        on(parseControl(JSON.parse(m.content.toString())));
      } catch (e) {
        console.error('[control] ignoring malformed control message', e); // never let one bad message kill a role
      }
    },
    { noAck: true },
  );
}
