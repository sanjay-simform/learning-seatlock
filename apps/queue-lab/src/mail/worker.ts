import { Job, Queue, Worker } from 'bullmq';
import { createTransport } from 'nodemailer';
import { newRedis, PREFIX } from '../shared';
import {
  acquire,
  BATCH_Q,
  BatchJob,
  CAMPAIGN_Q,
  CampaignJob,
  campKey,
  DeadLetter,
  DLQ,
  getRate,
  LOOKAHEAD,
  recipient,
  WORKERS_KEY,
} from './shared';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export function startMailWorker(id: string, opts: { smtpHost?: string; smtpPort: number; concurrency?: number }) {
  const conn = newRedis(); // shared by the queues + commands; each Worker duplicates its own blocking connection
  const hb = newRedis();
  const batchQ = new Queue<BatchJob>(BATCH_Q, { connection: conn, prefix: PREFIX });
  const dlq = new Queue<DeadLetter>(DLQ, { connection: conn, prefix: PREFIX });
  const transport = createTransport({
    host: opts.smtpHost ?? '127.0.0.1',
    port: opts.smtpPort,
    pool: true,
    maxConnections: 5,
    ignoreTLS: true,
  });
  let sent = 0;
  let active = 0;

  // One campaign = one planner job. It enqueues batches only while fewer than LOOKAHEAD are waiting, and reads the
  // rate limit at that moment: a UI change therefore reaches the NEXT batches, never ones already enqueued.
  // The cursor lives in the campaign hash and batch jobIds are deterministic, so a restarted planner resumes safely.
  const planner = new Worker<CampaignJob>(
    CAMPAIGN_Q,
    async (job) => {
      const c = job.data;
      const ck = campKey(c.cid);
      for (;;) {
        const [status, enq] = await conn.hmget(ck, 'status', 'enqueued');
        const next = Number(enq);
        if (status === 'cancelled' || next >= c.total) return;
        if ((await batchQ.getWaitingCount()) >= LOOKAHEAD) {
          await sleep(200);
          continue;
        }
        const ratePerMin = await getRate(conn);
        const to = Array.from({ length: Math.min(c.batchSize, c.total - next) }, (_, k) => recipient(next + k, c));
        await batchQ.add(
          'batch',
          { cid: c.cid, total: c.total, to, ratePerMin, subject: c.subject },
          {
            jobId: `${c.cid}-b${next}`,
            attempts: c.attempts,
            backoff: { type: 'exponential', delay: c.backoffMs },
            removeOnComplete: { age: 3600 },
            removeOnFail: { age: 3600 },
          },
        );
        await conn.hset(ck, { enqueued: next + to.length, lastRate: ratePerMin });
      }
    },
    { connection: newRedis(), prefix: PREFIX, concurrency: 2 },
  );

  // count one recipient as final (sent / bounced / dead); the campaign is done when every recipient is final
  async function settle(cid: string, total: number, field: 'sent' | 'bounced' | 'dead') {
    const ck = campKey(cid);
    await conn.hincrby(ck, field, 1);
    if ((await conn.hincrby(ck, 'settled', 1)) >= total) {
      await conn.hsetnx(ck, 'finishedAt', Date.now());
      if ((await conn.hget(ck, 'status')) === 'running') await conn.hset(ck, 'status', 'done');
    }
  }
  const deadLetter = (d: Omit<DeadLetter, 'failedAt'>) =>
    dlq.add('dead', { ...d, failedAt: Date.now() }, { removeOnComplete: false, removeOnFail: false });

  const sender = new Worker<BatchJob>(
    BATCH_Q,
    async (job: Job<BatchJob>) => {
      active++;
      try {
        const { cid, total, to, ratePerMin, subject } = job.data;
        const ck = campKey(cid);
        const pending: string[] = [];
        const final = job.attemptsMade + 1 >= (job.opts.attempts ?? 1);
        for (const rcpt of to) {
          if ((await conn.hget(ck, 'status')) === 'cancelled') return;
          await acquire(conn, ratePerMin);
          try {
            await transport.sendMail({ from: 'bulk@lab.test', to: rcpt, subject, text: `Hello ${rcpt}` });
            sent++;
            await settle(cid, total, 'sent');
          } catch (e) {
            const err = e as Error & { responseCode?: number };
            if (err.responseCode !== undefined && err.responseCode >= 500) {
              // permanent: retrying cannot help
              await deadLetter({ cid, to: rcpt, reason: 'bounced', error: err.message });
              await settle(cid, total, 'bounced');
            } else if (final) {
              await deadLetter({ cid, to: rcpt, reason: 'dead', error: `retries exhausted: ${err.message}` });
              await settle(cid, total, 'dead');
            } else {
              pending.push(rcpt);
            }
          }
        }
        if (pending.length === 0) return;
        // only the recipients not yet delivered are retried: BullMQ re-runs this job after the exponential backoff
        await job.updateData({ ...job.data, to: pending });
        await conn.hincrby(ck, 'retried', pending.length);
        throw new Error(`${pending.length} temporary failures, retrying`);
        // ponytail: a crash between sendMail and the counters/updateData re-sends that recipient (at-least-once);
        // a per-campaign sent set in Redis would make it exactly-once.
      } finally {
        active--;
      }
    },
    { connection: newRedis(), prefix: PREFIX, concurrency: opts.concurrency ?? 2 },
  );

  for (const w of [planner, sender]) w.on('error', (e) => console.error(`[${id}] worker error`, e.message));
  const timer = setInterval(
    () => void hb.hset(WORKERS_KEY, id, JSON.stringify({ ts: Date.now(), sent, active })).catch(() => undefined),
    1000,
  );

  return {
    async close(): Promise<void> {
      clearInterval(timer);
      await Promise.all([planner.close(), sender.close()]);
      await Promise.all([batchQ.close(), dlq.close()]);
      transport.close();
      await hb.hdel(WORKERS_KEY, id);
      conn.disconnect();
      hb.disconnect();
    },
  };
}
