// Happy-path e2e: starts the real sim + aggregator + anomaly + ui roles (tsx src/main.ts <role>) against the
// Compose RabbitMQ and checks that data flows sim -> consumers -> ui (HTTP + SSE). Needs the `queues` service up.
// Every broker object is prefixed with a unique STREAM_LAB_PREFIX and deleted in afterAll, so the real
// `stream-lab.*` objects are never touched and a rerun starts clean. Spawn/kill/poll helpers are copied from
// apps/workflow/test/test-helpers.ts (Nx tags forbid importing another app's test dir).

import { type ChildProcess, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import net from 'node:net';
import path from 'node:path';
import amqp from 'amqplib';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { SHARDS, VEHICLES } from '../src/logic';

// shared.ts reads the prefix at import time, so set it before the dynamic import in beforeAll
// (no top-level await: this app compiles as CommonJS).
const PREFIX = `t-${randomUUID().slice(0, 8)}`;
process.env['STREAM_LAB_PREFIX'] = PREFIX;
if (!PREFIX || PREFIX === 'stream-lab') throw new Error('refusing to run without a unique STREAM_LAB_PREFIX');
let shared: typeof import('../src/shared') | undefined;
const loaded = (): typeof import('../src/shared') => {
  if (!shared) throw new Error('../src/shared not loaded yet');
  return shared;
};

const APP_DIR = path.resolve(__dirname, '..');
const REPO_ROOT = path.resolve(APP_DIR, '../..');
const TSX_BIN = path.join(REPO_ROOT, 'node_modules/.bin/tsx');
const TAIL_BYTES = 4096;

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/** Polls `fn` until it returns a value other than undefined, or throws at the deadline. */
async function waitFor<T>(fn: () => T | undefined | Promise<T | undefined>, timeoutMs: number, what: string): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v !== undefined) return v;
    if (Date.now() > deadline) throw new Error(`timed out after ${timeoutMs}ms waiting for ${what}`);
    await sleep(250);
  }
}

/** SIGKILL the whole process group and wait for the top-level process to exit. */
function killGroup(proc: ChildProcess | undefined): Promise<void> {
  return new Promise((resolve) => {
    if (!proc?.pid || proc.exitCode !== null || proc.signalCode !== null) {
      resolve();
      return;
    }
    proc.once('exit', () => resolve());
    try {
      process.kill(-proc.pid, 'SIGKILL');
    } catch {
      resolve(); // already gone
    }
  });
}

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.once('error', reject);
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      const port = typeof addr === 'object' && addr ? addr.port : 0;
      srv.close(() => (port ? resolve(port) : reject(new Error('could not find a free port'))));
    });
  });
}

interface Role {
  name: string;
  proc: ChildProcess;
  tail: () => string;
}

const roles: Role[] = [];
let port = 0;

function spawnRole(name: string): Role {
  // Strip NX_* so a run under `nx test` never trips Nx's recursive-task guard.
  const clean = Object.fromEntries(Object.entries(process.env).filter(([k]) => !k.startsWith('NX_')));
  const proc = spawn(TSX_BIN, ['src/main.ts', name], {
    cwd: APP_DIR,
    env: { ...clean, STREAM_LAB_PREFIX: PREFIX, PORT: String(port), RABBITMQ_URL: loaded().amqpUrl() },
    stdio: ['ignore', 'pipe', 'pipe'],
    detached: true, // own process group: tsx spawns a nested node process
  });
  let out = '';
  const drain = (d: Buffer): void => {
    out = (out + d.toString()).slice(-TAIL_BYTES); // diagnostics only; also keeps the pipe from filling
  };
  proc.stdout?.on('data', drain);
  proc.stderr?.on('data', drain);
  const role = { name, proc, tail: () => out };
  roles.push(role);
  return role;
}

/** Throws (with the role's output tail) if any spawned role has already exited. */
function assertRolesAlive(): void {
  for (const r of roles) {
    if (r.proc.exitCode !== null || r.proc.signalCode !== null) {
      throw new Error(`role ${r.name} exited early (code ${r.proc.exitCode}, signal ${r.proc.signalCode}):\n${r.tail()}`);
    }
  }
}

const baseUrl = (): string => `http://127.0.0.1:${port}`;

interface Snapshot {
  ts: number;
  full: boolean;
  n: number;
  v: [number, number, number, number][];
  zones: number[];
  m: { pub: number; aggregator: number; anomaly: number; uiFeed: number; rate: number; slow: boolean };
  stale: { pub: boolean; agg: boolean; anomaly: boolean };
  alerts: unknown[];
}

/** Yields the parsed `data:` frames of an SSE response body until the stream ends or is aborted. */
async function* sseFrames(res: Response): AsyncGenerator<Snapshot> {
  if (!res.body) throw new Error('SSE response has no body');
  const reader = res.body.getReader();
  const decoder = new TextDecoder();
  let buf = '';
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return;
    buf += decoder.decode(value, { stream: true });
    let end: number;
    while ((end = buf.indexOf('\n\n')) !== -1) {
      const frame = buf.slice(0, end);
      buf = buf.slice(end + 2);
      const data = frame
        .split('\n')
        .filter((l) => l.startsWith('data: '))
        .map((l) => l.slice('data: '.length))
        .join('');
      if (data) yield JSON.parse(data) as Snapshot;
    }
  }
}

/** Deletes one broker object on its own channel: deleting an absent queue closes the channel with an error. */
async function tryDelete(conn: amqp.ChannelModel, op: (ch: amqp.Channel) => Promise<unknown>): Promise<void> {
  try {
    const ch = await conn.createChannel();
    ch.on('error', () => undefined);
    try {
      await op(ch);
    } finally {
      await ch.close().catch(() => undefined);
    }
  } catch {
    // missing object or closed channel: nothing left to clean
  }
}

describe('stream-lab pipeline (e2e, needs Compose `queues`)', () => {
  beforeAll(async () => {
    if (!existsSync(TSX_BIN)) throw new Error(`${TSX_BIN} not found: run pnpm install`);
    const mod = await import('../src/shared.js');
    shared = mod;
    try {
      const probe = await amqp.connect(mod.amqpUrl());
      await probe.close();
    } catch (e) {
      throw new Error(`RabbitMQ not reachable (RABBITMQ_URL / default localhost:5672): start the Compose \`queues\` service. ${String(e)}`);
    }
    port = await freePort();
    for (const name of ['ui', 'aggregator', 'anomaly', 'sim']) spawnRole(name);
    await waitFor(
      async () => {
        assertRolesAlive();
        try {
          return (await fetch(`${baseUrl()}/`)).status === 200 ? true : undefined;
        } catch {
          return undefined;
        }
      },
      30_000,
      'ui to answer GET /',
    );
  }, 60_000);

  afterAll(async () => {
    await Promise.all(roles.map((r) => killGroup(r.proc)));
    if (!shared) return; // beforeAll failed before anything was created
    const { EX_CONTROL, EX_PINGS, Q_OUT, ROLES, amqpUrl, pingQueue } = shared;
    let conn: amqp.ChannelModel | undefined;
    try {
      conn = await amqp.connect(amqpUrl());
    } catch {
      return; // broker unreachable: beforeAll already failed loudly
    }
    try {
      for (const role of ROLES) {
        for (let s = 0; s < SHARDS; s++) await tryDelete(conn, (ch) => ch.deleteQueue(pingQueue(role, s)));
      }
      await tryDelete(conn, (ch) => ch.deleteQueue(Q_OUT));
      await tryDelete(conn, (ch) => ch.deleteExchange(EX_PINGS));
      await tryDelete(conn, (ch) => ch.deleteExchange(EX_CONTROL));
    } finally {
      await conn.close().catch(() => undefined);
    }
  }, 30_000);

  it(
    'serves the page, streams snapshots that show data flowing end to end, and accepts control',
    async () => {
      // 1. GET /
      const page = await fetch(`${baseUrl()}/`);
      expect(page.status).toBe(200);
      expect(page.headers.get('content-type')).toContain('text/html');
      expect((await page.text()).length).toBeGreaterThan(0);

      // 2. SSE headers + first full snapshot
      const abort = new AbortController();
      try {
        const res = await fetch(`${baseUrl()}/api/sse`, { signal: abort.signal });
        expect(res.status).toBe(200);
        expect(res.headers.get('content-type')).toContain('text/event-stream');
        const frames = sseFrames(res);

        const first = (await frames.next()).value;
        if (!first) throw new Error('SSE stream ended before the first snapshot');
        expect(first.full).toBe(true);
        for (const key of ['ts', 'n', 'v', 'zones', 'm', 'stale', 'alerts'] as const) expect(first).toHaveProperty(key);

        // 3. later snapshots show the pipeline working (v arrives as deltas, so accumulate it across frames)
        let sawPositions = first.v.length > 0;
        let working: Snapshot | undefined;
        const deadline = Date.now() + 40_000;
        while (!working) {
          assertRolesAlive();
          if (Date.now() > deadline) throw new Error('timed out waiting for a snapshot showing the pipeline working');
          const next = await frames.next();
          if (next.done) throw new Error('SSE stream ended early');
          const s = next.value;
          if (s.v.length > 0) sawPositions = true;
          if (s.m.pub > 0 && s.m.aggregator > 0 && s.n === VEHICLES && s.stale.pub === false && s.stale.agg === false) working = s;
        }
        expect(working.n).toBe(VEHICLES);
        expect(sawPositions).toBe(true);

        // 4. control: valid PUT -> 204, then snapshots show the new rate
        const put = await fetch(`${baseUrl()}/api/control`, {
          method: 'PUT',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ rate: 500 }),
        });
        expect(put.status).toBe(204);
        const rateDeadline = Date.now() + 10_000;
        for (;;) {
          if (Date.now() > rateDeadline) throw new Error('timed out waiting for m.rate === 500');
          const next = await frames.next();
          if (next.done) throw new Error('SSE stream ended early');
          if (next.value.m.rate === 500) break;
        }
      } finally {
        abort.abort();
      }
    },
    90_000,
  );
});
