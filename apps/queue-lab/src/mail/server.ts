import { randomBytes } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { createServer as httpServer, IncomingMessage, ServerResponse } from 'node:http';
import { join } from 'node:path';
import { Queue } from 'bullmq';
import { newRedis, PREFIX } from '../shared';
import { clamp, readJson } from '../server';
import {
  BATCH_Q,
  BatchJob,
  CAMPAIGN_Q,
  CampaignJob,
  CAMPAIGNS_KEY,
  campKey,
  CONFIG_KEY,
  DeadLetter,
  DLQ,
  getRate,
  MAX_RATE,
  WORKERS_KEY,
} from './shared';

const CID = /^[0-9a-f]{8}$/;

export async function createMailServer(opts: { port: number }) {
  const redis = newRedis();
  const campaignQ = new Queue<CampaignJob>(CAMPAIGN_Q, { connection: redis, prefix: PREFIX });
  const batchQ = new Queue<BatchJob>(BATCH_Q, { connection: redis, prefix: PREFIX });
  const dlq = new Queue<DeadLetter>(DLQ, { connection: redis, prefix: PREFIX });
  const html = readFileSync(join(__dirname, '..', '..', 'public', 'mail.html'));

  const json = (res: ServerResponse, code: number, body: unknown) =>
    res.writeHead(code, { 'content-type': 'application/json' }).end(JSON.stringify(body));

  async function state() {
    const ids = await redis.zrevrange(CAMPAIGNS_KEY, 0, 9);
    const [campaigns, workers, ratePerMin, bc, dc] = await Promise.all([
      Promise.all(ids.map(async (id) => ({ id, ...(await redis.hgetall(campKey(id))) }))),
      redis.hgetall(WORKERS_KEY),
      getRate(redis),
      batchQ.getJobCounts('waiting', 'active', 'delayed', 'failed'),
      dlq.getJobCounts('waiting'),
    ]);
    const now = Date.now();
    const live = Object.entries(workers)
      .map(([id, v]) => ({ id, ...(JSON.parse(v) as { ts: number; sent: number; active: number }) }))
      .filter((w) => now - w.ts < 3500);
    return { ratePerMin, batches: bc, dlq: dc['waiting'] ?? 0, campaigns, workers: live };
  }

  async function route(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? '/', 'http://x');
    const p = url.pathname;
    if (req.method === 'GET' && p === '/') {
      res.writeHead(200, { 'content-type': 'text/html' }).end(html);
    } else if (req.method === 'GET' && p === '/api/mail/state') {
      json(res, 200, await state());
    } else if (req.method === 'PUT' && p === '/api/mail/config') {
      const b = await readJson(req);
      const rate = b['ratePerMin'];
      if (typeof rate !== 'number' || !Number.isInteger(rate) || rate < 1 || rate > MAX_RATE)
        throw new Error(`ratePerMin must be an integer 1..${MAX_RATE}`);
      await redis.hset(CONFIG_KEY, 'ratePerMin', rate);
      json(res, 200, { ratePerMin: rate });
    } else if (req.method === 'POST' && p === '/api/mail/campaigns') {
      const b = await readJson(req);
      const pct = (k: string) => clamp(b[k], 0, 100, 0);
      const c: CampaignJob = {
        cid: randomBytes(4).toString('hex'),
        total: Math.floor(clamp(b['total'], 1, 1_000_000, 1000)),
        batchSize: Math.floor(clamp(b['batchSize'], 1, 1000, 500)),
        attempts: Math.floor(clamp(b['attempts'], 1, 10, 5)),
        backoffMs: Math.floor(clamp(b['backoffMs'], 10, 60_000, 2000)),
        subject: typeof b['subject'] === 'string' ? b['subject'].slice(0, 200) : 'Hello from queue-lab',
        bouncePct: Math.floor(pct('bouncePct')),
        flakyPct: Math.floor(pct('flakyPct')),
        deadPct: Math.floor(pct('deadPct')),
      };
      if (c.bouncePct + c.flakyPct + c.deadPct > 100) throw new Error('bounce+flaky+dead pct must be <= 100');
      await redis.hset(campKey(c.cid), {
        total: c.total, enqueued: 0, sent: 0, bounced: 0, dead: 0, retried: 0, settled: 0,
        lastRate: 0, status: 'running', createdAt: Date.now(), subject: c.subject,
        attempts: c.attempts, batchSize: c.batchSize,
      });
      await redis.zadd(CAMPAIGNS_KEY, Date.now(), c.cid);
      await campaignQ.add('campaign', c, { jobId: c.cid, removeOnComplete: { age: 3600 }, removeOnFail: { age: 3600 } });
      json(res, 202, { id: c.cid });
    } else if (req.method === 'POST' && /^\/api\/mail\/campaigns\/[^/]+\/cancel$/.test(p)) {
      const cid = p.split('/')[4] ?? '';
      if (!CID.test(cid) || !(await redis.exists(campKey(cid)))) json(res, 404, { error: 'unknown campaign' });
      else {
        await redis.hset(campKey(cid), 'status', 'cancelled');
        json(res, 200, { id: cid });
      }
    } else if (req.method === 'GET' && p === '/api/mail/dlq') {
      const jobs = await dlq.getJobs(['waiting'], 0, 19);
      json(res, 200, { count: (await dlq.getJobCounts('waiting'))['waiting'] ?? 0, sample: jobs.map((j) => j.data) });
    } else if (req.method === 'POST' && p === '/api/mail/dlq/requeue') {
      // un-settle each dead letter (so the campaign counts add up again), then send it as a fresh batch of attempts
      const limit = Math.floor(clamp((await readJson(req))['limit'], 1, 1000, 1000));
      const jobs = await dlq.getJobs(['waiting'], 0, limit - 1);
      const byCampaign = new Map<string, DeadLetter[]>();
      for (const j of jobs) byCampaign.set(j.data.cid, [...(byCampaign.get(j.data.cid) ?? []), j.data]);
      const ratePerMin = await getRate(redis);
      for (const [cid, items] of byCampaign) {
        const ck = campKey(cid);
        const [total, attempts] = await redis.hmget(ck, 'total', 'attempts');
        for (const d of items) {
          await redis.hincrby(ck, d.reason, -1);
          await redis.hincrby(ck, 'settled', -1);
        }
        await redis.hdel(ck, 'finishedAt');
        await batchQ.add(
          'batch',
          { cid, total: Number(total), to: items.map((d) => d.to), ratePerMin, subject: (await redis.hget(ck, 'subject')) ?? '', },
          {
            attempts: Number(attempts) || 5,
            backoff: { type: 'exponential', delay: 2000 },
            removeOnComplete: { age: 3600 },
            removeOnFail: { age: 3600 },
          },
        );
      }
      await Promise.all(jobs.map((j) => j.remove()));
      json(res, 200, { requeued: jobs.length });
    } else {
      json(res, 404, { error: 'not found' });
    }
  }

  const http = httpServer((req, res) => void route(req, res).catch((e: Error) => json(res, 400, { error: e.message })));
  await new Promise<void>((r) => http.listen(opts.port, r));
  return {
    port: (http.address() as { port: number }).port,
    async close(): Promise<void> {
      await new Promise<void>((r) => http.close(() => r()));
      await Promise.all([campaignQ.close(), batchQ.close(), dlq.close()]);
      redis.disconnect();
    },
  };
}
