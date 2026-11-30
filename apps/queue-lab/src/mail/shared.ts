import type Redis from 'ioredis';

export const CAMPAIGN_Q = 'lab-mail-campaign'; // one job per campaign: the planner that feeds batches
export const BATCH_Q = 'lab-mail-batch'; // one job per ~500 recipients: sent by any worker
export const DLQ = 'lab-mail-dlq'; // no worker: dead letters wait here for inspection / requeue
export const CONFIG_KEY = 'lab:mail:config'; // hash: ratePerMin
export const BUCKET_KEY = 'lab:mail:bucket'; // token bucket shared by every worker
export const WORKERS_KEY = 'lab:mail:workers'; // hash: id -> JSON heartbeat
export const CAMPAIGNS_KEY = 'lab:mail:campaigns'; // zset: campaignId by createdAt
export const LOOKAHEAD = 2; // planner keeps at most this many batches waiting, so a rate change reaches the next batches fast
export const DEFAULT_RATE = 600;
export const MAX_RATE = 1_000_000;
export const campKey = (cid: string): string => `lab:mail:c:${cid}`;

export interface CampaignJob {
  cid: string;
  total: number;
  batchSize: number;
  attempts: number;
  backoffMs: number;
  subject: string;
  bouncePct: number; // % of recipients the SMTP server rejects permanently (5xx) -> DLQ at once
  flakyPct: number; // % that get a temporary 4xx on the first 2 tries, then succeed (exercises retries)
  deadPct: number; // % that always get a temporary 4xx -> DLQ once retries are exhausted
}

export interface BatchJob {
  cid: string;
  total: number;
  to: string[]; // still-pending recipients; shrinks as attempts succeed
  ratePerMin: number; // snapshot taken when the batch was enqueued; later UI changes do not touch it
  subject: string;
}

export interface DeadLetter {
  cid: string;
  to: string;
  reason: 'bounced' | 'dead'; // = the campaign counter it was counted under
  error: string;
  failedAt: number;
}

/** Deterministic recipient; the fake SMTP server derives its behaviour from the local-part prefix. */
export function recipient(i: number, c: Pick<CampaignJob, 'bouncePct' | 'flakyPct' | 'deadPct'>): string {
  const slot = i % 100;
  if (slot < c.bouncePct) return `bounce-${i}@example.test`;
  if (slot < c.bouncePct + c.flakyPct) return `flaky-${i}@example.test`;
  if (slot < c.bouncePct + c.flakyPct + c.deadPct) return `dead-${i}@example.test`;
  return `user-${i}@example.test`;
}

export async function getRate(r: Redis): Promise<number> {
  const v = Number(await r.hget(CONFIG_KEY, 'ratePerMin'));
  return Number.isInteger(v) && v >= 1 ? Math.min(v, MAX_RATE) : DEFAULT_RATE;
}

// Token bucket in one Lua call so every worker draws from the same bucket (Redis TIME = one clock for all).
// rate/capacity come from the caller (the batch's snapshot); returns 0 = token taken, else ms to wait.
const TAKE = `
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local rate, cap = tonumber(ARGV[1]), tonumber(ARGV[2])
local b = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(b[1]) or cap
local ts = tonumber(b[2]) or now
tokens = math.min(cap, tokens + math.max(0, now - ts) * rate)
local wait = 0
if tokens >= 1 then tokens = tokens - 1 else wait = math.ceil((1 - tokens) / rate) end
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', KEYS[1], 120000)
return wait`;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Blocks until one send slot is free under `ratePerMin` (burst = 1s worth). */
export async function acquire(r: Redis, ratePerMin: number): Promise<void> {
  const perMs = ratePerMin / 60_000;
  const cap = Math.max(1, Math.ceil(ratePerMin / 60));
  for (;;) {
    const wait = Number(await r.eval(TAKE, 1, BUCKET_KEY, perMs, cap));
    if (wait <= 0) return;
    await sleep(Math.max(wait, 2));
  }
}
