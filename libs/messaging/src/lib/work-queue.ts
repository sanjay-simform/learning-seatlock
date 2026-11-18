// The only place amqplib is imported. Owns topology, publish, and consume-with-retry for
// RabbitMQ work queues. See .claude/rules/messaging.md#rabbitmq-topology.
//
// Retry: a failing message is republished to the delayed exchange with an escalating
// x-delay, x-retry-count+1 and x-last-error (the failure's message), then acked. Once
// retries are exhausted it is published straight to the DLX (routing key of its DLQ) with
// the final failure in x-last-error, then acked -- a nack cannot add headers, so the
// broker's own dead-lettering would lose the last reason. Consequence: these dead letters
// carry no x-death (only nack's fallback path, below, produces one).
//
// Handlers run inside runWithCorrelation(envelope.correlationId, envelope.eventId), so
// their log lines (and this file's failure lines) carry the ids -- architecture.md inv. 7.

import { connect, type Channel, type ChannelModel, type ConfirmChannel, type ConsumeMessage, type Message } from 'amqplib';
import type { Envelope } from '@seatlock/contracts';
import { createLogger, runWithCorrelation } from '@seatlock/logging';
import { unpackEnvelope, type PackedEnvelope } from './envelope.js';

export const RETRY_DELAYS_MS = [1_000, 5_000, 30_000] as const;
const DEFAULT_PREFETCH = 10;
const MAX_ERROR_HEADER_CHARS = 500;
const DEAD_LETTER_HOOK_ATTEMPTS = 3;
const DEAD_LETTER_HOOK_BACKOFF_MS = 200;

export interface QueueSpec {
  readonly name: string;
  readonly routingKey: string;
  /** This queue's dead-letter queue. */
  readonly dlq: string;
}

export function topology(prefix = '') {
  const p = (s: string) => `${prefix}${s}`;
  const spec = (queue: string, routingKey: string): QueueSpec => ({
    name: p(`q.${queue}`),
    routingKey,
    dlq: p(`q.dlq.${queue}`),
  });
  return {
    work: p('seatlock.work'),
    delayed: p('seatlock.delayed'),
    dlx: p('seatlock.dlx'),
    queues: {
      holdExpire: spec('hold.expire', 'hold.expire'),
      notifyEmail: spec('notify.email', 'notify.email'),
      paymentCharge: spec('payment.charge', 'payment.charge'),
      paymentRefund: spec('payment.refund', 'payment.refund'),
      // Delayed-publish target (payment timeout timer), like holdExpire.
      paymentTimeout: spec('payment.timeout', 'payment.timeout'),
    },
  };
}

function dlqKey(queue: QueueSpec): string {
  return `dlq.${queue.routingKey}`;
}

export interface PublishOptions {
  readonly delayMs?: number;
  readonly retryCount?: number;
  readonly messageId?: string;
  readonly headers?: Record<string, unknown>;
}

export interface DeadLetter {
  readonly messageId: string | undefined;
  readonly headers: Record<string, unknown>;
  readonly body: Buffer;
}

type Handler = (envelope: Envelope, raw: ConsumeMessage) => Promise<void>;
/** Called once a decodable message has been published to the DLX (not on the nack fallback or for undecodable bytes). */
export type DeadLetterHook = (envelope: Envelope, lastError: string) => Promise<void>;

function messageIdOf(msg: Message): string | undefined {
  const id: unknown = msg.properties.messageId;
  return typeof id === 'string' ? id : undefined;
}

function retryCountOf(msg: Message): number {
  const rc: unknown = msg.properties.headers?.['x-retry-count'];
  return typeof rc === 'number' ? rc : 0;
}

function headersOf(msg: Message): Record<string, unknown> {
  return { ...(msg.properties.headers ?? {}) };
}

export class WorkQueue {
  private readonly names: ReturnType<typeof topology>;
  private readonly retryDelaysMs: readonly number[];
  private readonly url: string;
  private conn?: ChannelModel;
  private pub?: ConfirmChannel;
  private declared: readonly QueueSpec[] = [];
  private readonly consumerChannels: Channel[] = [];
  private closing = false;

  constructor(opts: { url?: string; prefix?: string; retryDelaysMs?: readonly number[] } = {}) {
    this.url = opts.url ?? process.env['RABBITMQ_URL'] ?? 'amqp://seatlock:seatlock@localhost:5672';
    this.names = topology(opts.prefix ?? '');
    this.retryDelaysMs = opts.retryDelaysMs ?? RETRY_DELAYS_MS;
  }

  /** Connects and idempotently declares exchanges + the given queues (and their DLQs). */
  async connect(queues: readonly QueueSpec[]): Promise<void> {
    if (this.conn) throw new Error('WorkQueue already connected');
    const conn = await connect(this.url);
    this.conn = conn;
    // amqplib throws from its socket handler on an 'error' with no listener. 'close'
    // always follows an error, so log here and decide in the 'close' handler.
    conn.on('error', (err: Error) => logError('connection error', err));
    conn.on('close', () => {
      if (!this.closing) fatal('connection closed unexpectedly; consumers are gone');
    });
    this.pub = await conn.createConfirmChannel();
    // A failure on the publish channel also rejects the in-flight publish/RPC, which
    // surfaces it to the caller; this listener only keeps amqplib from throwing.
    this.pub.on('error', (err: Error) => logError('publish channel error', err));
    const { work, delayed, dlx } = this.names;
    await this.pub.assertExchange(work, 'topic', { durable: true });
    await this.pub.assertExchange(dlx, 'topic', { durable: true });
    // 'direct', not 'topic': with RabbitMQ 4.2.9 + plugin 4.2.0, an x-delayed-type of
    // 'topic' routes nothing (NO_ROUTE even for exact-match bindings, delayed or not) —
    // found by probing the live broker. Every binding here is an exact routing key, so
    // direct routing is equivalent.
    await this.pub.assertExchange(delayed, 'x-delayed-message', {
      durable: true,
      arguments: { 'x-delayed-type': 'direct' },
    });
    for (const q of queues) {
      await this.pub.assertQueue(q.name, {
        durable: true,
        arguments: { 'x-dead-letter-exchange': dlx, 'x-dead-letter-routing-key': dlqKey(q) },
      });
      await this.pub.bindQueue(q.name, work, q.routingKey);
      await this.pub.bindQueue(q.name, delayed, q.routingKey);
      await this.pub.assertQueue(q.dlq, { durable: true });
      await this.pub.bindQueue(q.dlq, dlx, dlqKey(q));
    }
    this.declared = queues;
    // A server-closed channel stays dead: every later publish (including retry scheduling)
    // would fail, turning each handler failure into nack(requeue) -> immediate redelivery, a
    // hot loop with no backoff. Same policy as consumer channels: crash loudly. Armed only
    // after declaration so a declare failure rejects connect() instead.
    this.pub.on('close', () => {
      if (!this.closing) fatal('publish channel closed unexpectedly; retries cannot be scheduled');
    });
  }

  publish(routingKey: string, packed: PackedEnvelope, opts: PublishOptions = {}): Promise<void> {
    return this.publishRaw(routingKey, Buffer.from(packed.bytes), {
      ...opts,
      headers: { ...packed.headers, ...opts.headers },
      messageId: opts.messageId ?? packed.eventId,
    });
  }

  /** Publishes and resolves once the broker confirms (rejects if it nacks). */
  publishRaw(routingKey: string, body: Buffer, opts: PublishOptions = {}): Promise<void> {
    const delayed = opts.delayMs !== undefined && opts.delayMs > 0;
    return this.publishTo(delayed ? this.names.delayed : this.names.work, routingKey, body, opts);
  }

  private publishTo(exchange: string, routingKey: string, body: Buffer, opts: PublishOptions): Promise<void> {
    const ch = this.requirePub();
    const headers: Record<string, unknown> = { ...opts.headers };
    if (opts.retryCount !== undefined) headers['x-retry-count'] = opts.retryCount;
    if (opts.delayMs !== undefined && opts.delayMs > 0) headers['x-delay'] = opts.delayMs;
    else delete headers['x-delay'];
    return new Promise<void>((resolve, reject) => {
      ch.publish(
        exchange,
        routingKey,
        body,
        { persistent: true, headers, ...(opts.messageId ? { messageId: opts.messageId } : {}) },
        (err: unknown) => {
          if (err) reject(err instanceof Error ? err : new Error(`publish not confirmed: ${String(err)}`));
          else resolve();
        },
      );
    });
  }

  async consume(queue: QueueSpec, handler: Handler, opts: { prefetch?: number; onDeadLetter?: DeadLetterHook } = {}): Promise<void> {
    const ch = await this.requireConn().createChannel();
    this.consumerChannels.push(ch);
    ch.on('error', (err: Error) => logError(`consumer channel error on ${queue.name}`, err));
    ch.on('close', () => {
      if (!this.closing) fatal(`consumer channel for ${queue.name} closed unexpectedly`);
    });
    await ch.prefetch(opts.prefetch ?? DEFAULT_PREFETCH);
    await ch.consume(queue.name, (msg) => {
      if (!msg) return; // consumer cancelled by the broker (queue deleted); 'close' policy covers loss
      this.handle(ch, queue, msg, handler, opts.onDeadLetter).catch((err: unknown) =>
        // ack/nack only throw once the channel is closed; the broker redelivers the
        // unacked message, so log rather than crash.
        logError(`ack/nack failed on ${queue.name}`, err),
      );
    });
  }

  private async handle(ch: Channel, queue: QueueSpec, msg: ConsumeMessage, handler: Handler, onDeadLetter?: DeadLetterHook): Promise<void> {
    let envelope: Envelope;
    try {
      envelope = unpackEnvelope(msg.content);
    } catch (err) {
      // Undecodable: no envelope, so no correlation ids -- same retry -> DLQ path.
      await this.retryOrDeadLetter(ch, queue, msg, err);
      return;
    }
    const ctx = { correlationId: envelope.correlationId, causationId: envelope.eventId };
    await runWithCorrelation(ctx, async () => {
      try {
        await handler(envelope, msg);
      } catch (err) {
        await this.retryOrDeadLetter(ch, queue, msg, err, envelope, onDeadLetter);
        return;
      }
      ch.ack(msg); // outside the try: a failed ack must not be mistaken for a handler failure
    });
  }

  private async retryOrDeadLetter(ch: Channel, queue: QueueSpec, msg: ConsumeMessage,
    cause: unknown,
    envelope?: Envelope,
    onDeadLetter?: DeadLetterHook,
  ): Promise<void> {
    const retryCount = retryCountOf(msg);
    const messageId = messageIdOf(msg);
    const delay = this.retryDelaysMs[retryCount];
    logError(`handler failed on ${queue.name} (messageId=${messageId}, retryCount=${retryCount})`, cause);
    const headers = { ...headersOf(msg), 'x-last-error': errorText(cause) };
    const id = messageId ? { messageId } : {};
    if (delay === undefined) {
      try {
        await this.publishTo(this.names.dlx, dlqKey(queue), msg.content, { headers, ...id });
      } catch (err) {
        logError(`could not dead-letter on ${queue.name}; nacking to the DLX without x-last-error`, err);
        ch.nack(msg, false, false); // the queue's own DLX still lands it in the DLQ
        return;
      }
      if (envelope && onDeadLetter) {
        await this.runDeadLetterHook(queue, messageId, envelope, errorText(cause), onDeadLetter);
      }
      ch.ack(msg);
      return;
    }
    try {
      await this.publishRaw(queue.routingKey, msg.content, {
        delayMs: delay,
        retryCount: retryCount + 1,
        headers,
        ...id,
      });
    } catch (err) {
      logError(`could not schedule retry on ${queue.name}; requeueing`, err);
      ch.nack(msg, false, true); // put it back rather than lose it
      return;
    }
    ch.ack(msg);
  }

  /** The message is already in the DLQ (recoverable via ./x dlq), so exhausting the retries logs and moves on. */
  private async runDeadLetterHook(
    queue: QueueSpec,
    messageId: string | undefined,
    envelope: Envelope,
    lastError: string,
    hook: DeadLetterHook,
  ): Promise<void> {
    for (let attempt = 1; ; attempt++) {
      try {
        await hook(envelope, lastError);
        return;
      } catch (err) {
        if (attempt >= DEAD_LETTER_HOOK_ATTEMPTS) {
          logError(
            `onDeadLetter failed ${attempt}x on ${queue.name} (messageId=${messageId}, eventId=${envelope.eventId}, correlationId=${envelope.correlationId}); message stays in the DLQ`,
            err,
          );
          return;
        }
        await new Promise((r) => setTimeout(r, DEAD_LETTER_HOOK_BACKOFF_MS));
      }
    }
  }

  /** Current number of messages in the queue's DLQ. */
  async dlqDepth(queue: QueueSpec): Promise<number> {
    const ch = await this.tempChannel();
    try {
      return (await ch.checkQueue(queue.dlq)).messageCount;
    } finally {
      await ch.close();
    }
  }

  /** Reads up to `max` dead letters without removing them. */
  async peekDlq(queue: QueueSpec, max: number): Promise<DeadLetter[]> {
    const ch = await this.tempChannel();
    try {
      const out: DeadLetter[] = [];
      const taken: Message[] = [];
      for (let i = 0; i < max; i++) {
        const m = await ch.get(queue.dlq, { noAck: false });
        if (!m) break;
        taken.push(m);
        out.push({ messageId: messageIdOf(m), headers: headersOf(m), body: m.content });
      }
      for (const m of taken) ch.nack(m, false, true);
      return out;
    } finally {
      await ch.close();
    }
  }

  /** Moves the current dead letters back to the work exchange (retry count reset). Returns
   *  how many. Bounded by the DLQ depth at call time, so letters that die again while this
   *  runs are not looped forever. */
  async requeueDlq(queue: QueueSpec): Promise<number> {
    const ch = await this.tempChannel();
    try {
      const { messageCount } = await ch.checkQueue(queue.dlq);
      let n = 0;
      while (n < messageCount) {
        const m = await ch.get(queue.dlq, { noAck: false });
        if (!m) break;
        const headers = headersOf(m);
        delete headers['x-retry-count'];
        delete headers['x-death'];
        const messageId = messageIdOf(m);
        await this.publishRaw(queue.routingKey, m.content, { headers, ...(messageId ? { messageId } : {}) });
        ch.ack(m);
        n++;
      }
      return n;
    } finally {
      await ch.close();
    }
  }

  async close(): Promise<void> {
    this.closing = true;
    await this.conn?.close(); // closes every channel; unacked deliveries are requeued
  }

  /** Test cleanup: drop this instance's queues/exchanges (prefix-scoped), then close. */
  async destroyTopologyAndClose(): Promise<void> {
    this.closing = true;
    // Stop consumers first so deletes don't race in-flight deliveries/retries.
    await Promise.all(this.consumerChannels.splice(0).map((c) => c.close()));
    const ch = this.pub;
    if (ch) {
      for (const q of this.declared) {
        await ch.deleteQueue(q.name);
        await ch.deleteQueue(q.dlq);
      }
      for (const ex of [this.names.work, this.names.delayed, this.names.dlx]) {
        await ch.deleteExchange(ex);
      }
    }
    await this.close();
  }

  private async tempChannel(): Promise<Channel> {
    const ch = await this.requireConn().createChannel();
    // Failures here also reject the pending get/check RPC, which surfaces to the caller.
    ch.on('error', (err: Error) => logError('dlq channel error', err));
    return ch;
  }

  private requirePub(): ConfirmChannel {
    if (!this.pub) throw new Error('WorkQueue.connect() first');
    return this.pub;
  }
  private requireConn(): ChannelModel {
    if (!this.conn) throw new Error('WorkQueue.connect() first');
    return this.conn;
  }
}

// Lazy: @seatlock/messaging is imported by every app and script, and createLogger opens
// logs/work-queue.jsonl -- only processes that actually hit a failure should create it.
let logger: ReturnType<typeof createLogger> | undefined;

function logError(msg: string, err: unknown): void {
  logger ??= createLogger({ service: 'work-queue' });
  logger.error({ err }, msg);
}

function errorText(err: unknown): string {
  return (err instanceof Error ? err.message : String(err)).slice(0, MAX_ERROR_HEADER_CHARS);
}

// Same policy as EventConsumer: a consumer that silently stopped would wedge the queue, so
// crash loudly and let the supervisor restart the service. console.error, not pino: its
// async file stream could lose the line to the process.exit right after.
function fatal(msg: string): void {
  console.error(`[WorkQueue] fatal: ${msg}`);
  process.exit(1);
}
