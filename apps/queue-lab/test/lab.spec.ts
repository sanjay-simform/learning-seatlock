import { io as client, Socket } from 'socket.io-client';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { createServer } from '../src/server';
import { startWorker } from '../src/worker';

// Needs Redis (REDIS_URL, default dev Compose redis on :16379). Two servers + two workers in one process.
const waitFor = <T>(s: Socket, ev: string, pred: (x: T) => boolean = () => true) =>
  new Promise<T>((res, rej) => {
    const t = setTimeout(() => rej(new Error(`timeout waiting for ${ev}`)), 15_000);
    s.on(ev, (x: T) => {
      if (pred(x)) {
        clearTimeout(t);
        res(x);
      }
    });
  });

describe('queue-lab', () => {
  const closers: Array<() => Promise<void>> = [];
  let a: Awaited<ReturnType<typeof createServer>>;
  let b: Awaited<ReturnType<typeof createServer>>;
  let ca: Socket;
  let cb: Socket;

  beforeAll(async () => {
    a = await createServer({ port: 0, id: 'test-a' });
    b = await createServer({ port: 0, id: 'test-b' });
    const w1 = startWorker('test-w1', 3);
    const w2 = startWorker('test-w2', 3);
    closers.push(a.close, b.close, w1.close, w2.close);
    ca = client(`http://localhost:${a.port}`, { transports: ['websocket'] });
    cb = client(`http://localhost:${b.port}`, { transports: ['websocket'] });
    await Promise.all([waitFor(ca, 'hello'), waitFor(cb, 'hello')]);
  });

  afterAll(async () => {
    ca.close();
    cb.close();
    await Promise.all(closers.map((c) => c()));
  });

  it('a chat sent via server A reaches a client on server B (Redis adapter)', async () => {
    // the adapter's Redis subscription settles asynchronously after connect: re-send until delivered
    const got = waitFor<{ text: string; fromInstance: string }>(cb, 'chat');
    const resend = setInterval(() => ca.emit('chat', 'hi'), 200);
    try {
      expect(await got).toMatchObject({ text: 'hi', fromInstance: 'test-a' });
    } finally {
      clearInterval(resend);
    }
  });

  it('a job enqueued via server A completes and clients on both servers see it', async () => {
    const res = await fetch(`http://localhost:${a.port}/api/jobs`, {
      method: 'POST',
      body: JSON.stringify({ count: 1, failRate: 0, durationMs: 50 }),
    });
    const { ids } = (await res.json()) as { ids: string[] };
    const id = ids[0];
    const done = (s: Socket) => waitFor<{ id: string }>(s, 'job', (j: { id: string; state?: string }) => j.id === id && j.state === 'completed');
    await Promise.all([done(ca), done(cb)]);
  });

  it('a job that always fails retries then ends failed', async () => {
    const res = await fetch(`http://localhost:${b.port}/api/jobs`, {
      method: 'POST',
      body: JSON.stringify({ count: 1, failRate: 1, durationMs: 20 }),
    });
    const id = ((await res.json()) as { ids: string[] }).ids[0];
    const states: string[] = [];
    ca.on('job', (j: { id: string; state: string }) => j.id === id && states.push(j.state));
    await waitFor(ca, 'job', (j: { id: string; state: string }) => j.id === id && j.state === 'failed');
    expect(states).toContain('retrying');
  });

  it('stream: each outcome entry is consumed by exactly one server (consumer group) and replayable', async () => {
    const res = await fetch(`http://localhost:${a.port}/api/jobs`, {
      method: 'POST',
      body: JSON.stringify({ count: 6, failRate: 0, durationMs: 20 }),
    });
    const jobs = ((await res.json()) as { enqueued: number }).enqueued;
    expect(jobs).toBe(6);
    const seen: string[] = [];
    const onStream = (e: { id: string; type: string }) => e.type === 'completed' && seen.push(e.id);
    ca.on('stream', onStream);
    cb.on('stream', onStream);
    await vi.waitFor(() => expect(seen.length).toBeGreaterThanOrEqual(6), { timeout: 15_000 });
    expect(new Set(seen).size).toBe(seen.length); // never delivered to both servers
    const replay = (await (await fetch(`http://localhost:${b.port}/api/stream?from=${seen[0]}&count=200`)).json()) as { id: string }[];
    expect(replay.map((r) => r.id)).toEqual(expect.arrayContaining(seen));
  });

  it('sse: Last-Event-ID resumes after that entry, no older, no gap', async () => {
    const all = (await (await fetch(`http://localhost:${a.port}/api/stream?count=200`)).json()) as { id: string }[];
    expect(all.length).toBeGreaterThan(2);
    const pivot = all[all.length - 3]?.id as string;
    const ctl = new AbortController();
    const r = await fetch(`http://localhost:${a.port}/api/sse`, { headers: { 'last-event-id': pivot }, signal: ctl.signal });
    expect(r.headers.get('content-type')).toBe('text/event-stream');
    const dec = new TextDecoder();
    let buf = '';
    const want = all.slice(-2).map((x) => x.id);
    for await (const chunk of r.body as unknown as AsyncIterable<Uint8Array>) {
      buf += dec.decode(chunk);
      if (want.every((w) => buf.includes(`id: ${w}`))) break;
    }
    ctl.abort();
    expect(buf).not.toContain(`id: ${pivot}\n`);
    expect(buf.indexOf(`id: ${want[0]}`)).toBeLessThan(buf.indexOf(`id: ${want[1]}`));
  });

  it('rejects a malformed stream id', async () => {
    expect((await fetch(`http://localhost:${a.port}/api/stream?from=abc`)).status).toBe(400);
    expect((await fetch(`http://localhost:${a.port}/api/sse?from=abc`)).status).toBe(400);
  });

  it('rejects oversized bodies', async () => {
    const res = await fetch(`http://localhost:${a.port}/api/jobs`, { method: 'POST', body: 'x'.repeat(5000) });
    expect(res.status).toBe(400);
  });
});
