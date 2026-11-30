import { Queue } from 'bullmq';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { createMailServer } from '../src/mail/server';
import { BATCH_Q, CAMPAIGN_Q, DLQ } from '../src/mail/shared';
import { startFakeSmtp } from '../src/mail/smtp';
import { startMailWorker } from '../src/mail/worker';
import { newRedis, PREFIX } from '../src/shared';

// Needs Redis (default dev Compose redis on :16379). Fake SMTP + mail server + 2 workers in-process.
type Camp = Record<string, string>;

describe('bulk mailer', () => {
  const redis = newRedis();
  const closers: Array<() => Promise<void>> = [];
  const queues = [CAMPAIGN_Q, BATCH_Q, DLQ].map((n) => new Queue(n, { connection: redis, prefix: PREFIX }));
  let smtp: Awaited<ReturnType<typeof startFakeSmtp>>;
  let base: string;

  const call = async <T>(method: string, path: string, body?: unknown): Promise<T> => {
    const r = await fetch(base + path, { method, body: body === undefined ? undefined : JSON.stringify(body) });
    return (await r.json()) as T;
  };
  const campaign = async (id: string): Promise<Camp> => {
    const s = await call<{ campaigns: Array<Camp & { id: string }> }>('GET', '/api/mail/state');
    return s.campaigns.find((c) => c.id === id) ?? {};
  };
  const until = async (pred: () => Promise<boolean>, ms = 25_000) => {
    const t0 = Date.now();
    while (!(await pred())) {
      if (Date.now() - t0 > ms) throw new Error('timeout');
      await new Promise((r) => setTimeout(r, 100));
    }
  };

  beforeAll(async () => {
    await Promise.all(queues.map((q) => q.obliterate({ force: true })));
    await redis.del('lab:mail:bucket', 'lab:mail:config');
    smtp = await startFakeSmtp(0);
    const server = await createMailServer({ port: 0 });
    base = `http://localhost:${server.port}`;
    const w1 = startMailWorker('t-w1', { smtpPort: smtp.port, concurrency: 1 });
    const w2 = startMailWorker('t-w2', { smtpPort: smtp.port, concurrency: 1 });
    closers.push(w1.close, w2.close, server.close, smtp.close);
  });

  afterAll(async () => {
    await Promise.all(closers.map((c) => c()));
    await Promise.all(queues.map((q) => q.obliterate({ force: true }).then(() => q.close())));
    const keys = await redis.keys('lab:mail:*');
    if (keys.length) await redis.del(...keys);
    redis.disconnect();
  });

  it('delivers, retries temporary failures, dead-letters the rest; counts add up', async () => {
    await call('PUT', '/api/mail/config', { ratePerMin: 60_000 });
    const { id } = await call<{ id: string }>('POST', '/api/mail/campaigns', {
      total: 200, batchSize: 20, bouncePct: 5, flakyPct: 10, deadPct: 5, backoffMs: 50, attempts: 4,
    });
    await until(async () => (await campaign(id))['finishedAt'] !== undefined);
    const c = await campaign(id);
    // per 100 recipients: 5 bounce, 10 flaky (ok on 3rd try), 5 dead, 80 plain
    expect(c).toMatchObject({ settled: '200', sent: '180', bounced: '10', dead: '10' });
    expect(Number(c['retried'])).toBeGreaterThanOrEqual(20); // flaky ones were retried before succeeding
    expect(smtp.stats.accepted).toBe(180);
    const dl = await call<{ count: number; sample: Array<{ reason: string }> }>('GET', '/api/mail/dlq');
    expect(dl.count).toBe(20);
    expect(new Set(dl.sample.map((d) => d.reason))).toEqual(new Set(['bounced', 'dead']));
  });

  it('requeue moves dead letters back out of the DLQ and settles the campaign again', async () => {
    const r = await call<{ requeued: number }>('POST', '/api/mail/dlq/requeue', {});
    expect(r.requeued).toBe(20);
    // they fail again (same recipients), so the DLQ refills and counters return to the same totals
    await until(async () => ((await call<{ count: number }>('GET', '/api/mail/dlq')).count === 20));
    await until(async () => (await queues[1]!.getJobCounts('waiting', 'active', 'delayed')).delayed === 0);
  });

  it('a limit change applies to the next batches only; the global limit holds across workers', async () => {
    await call('PUT', '/api/mail/config', { ratePerMin: 600 }); // 10/s, burst 10
    const t0 = Date.now();
    const { id } = await call<{ id: string }>('POST', '/api/mail/campaigns', { total: 60, batchSize: 5 });
    await until(async () => Number((await campaign(id))['enqueued']) > 0);
    await call('PUT', '/api/mail/config', { ratePerMin: 60_000 });
    await until(async () => (await campaign(id))['finishedAt'] !== undefined);
    const jobs = await queues[1]!.getJobs(['completed']);
    const mine = jobs.filter((j) => j.data.cid === id).sort((a, b) => a.timestamp - b.timestamp || Number(a.id?.split('b')[1]) - Number(b.id?.split('b')[1]));
    expect(mine).toHaveLength(12);
    const rate = (n: number) => (mine.find((j) => j.id === `${id}-b${n * 5}`)?.data.ratePerMin);
    expect(rate(0)).toBe(600); // batch enqueued before the change keeps its limit
    expect(rate(11)).toBe(60_000); // batches enqueued after the change use the new one
    const slow = mine.filter((j) => j.data.ratePerMin === 600).length;
    expect(slow).toBeLessThanOrEqual(5); // at most the lookahead window + in-flight were created under the old limit
    // the first `slow` batches (>= 5 mails each) had to wait on the shared 10/s bucket
    expect(Date.now() - t0).toBeGreaterThan(((slow * 5 - 10) / 10) * 1000 * 0.8);
  });

  it('provider cap: sending above the SMTP limit gets 450s, retries run out, overflow goes to the DLQ', async () => {
    await redis.del('lab:mail:bucket');
    await call('PUT', '/api/mail/config', { ratePerMin: 60_000 }); // we do NOT respect the provider's cap here
    const before = { accepted: smtp.stats.accepted, throttled: smtp.stats.throttled };
    smtp.setCap(5, 60_000); // provider: 5 recipients per minute
    try {
      const { id } = await call<{ id: string }>('POST', '/api/mail/campaigns', { total: 12, batchSize: 4, attempts: 2, backoffMs: 50 });
      await until(async () => (await campaign(id))['finishedAt'] !== undefined);
      expect(await campaign(id)).toMatchObject({ settled: '12', sent: '5', dead: '7', bounced: '0' });
      expect(smtp.stats.accepted - before.accepted).toBe(5);
      expect(smtp.stats.throttled - before.throttled).toBeGreaterThanOrEqual(7);
      const dl = await call<{ sample: Array<{ error: string }> }>('GET', '/api/mail/dlq');
      expect(dl.sample.some((d) => d.error.includes('rate limit exceeded'))).toBe(true);
    } finally {
      smtp.setCap(Infinity);
    }
  });
});
