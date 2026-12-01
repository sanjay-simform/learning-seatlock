import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { createServer, type ServerResponse } from 'node:http';
import { type Control, EX_CONTROL, type OutMsg, Q_OUT, ROLES, type Role, connect, pingQueue } from './shared.js';
import { SHARDS, VEHICLES, type Ping, isOutMsg, isPing, parseControl } from './logic.js';

const SNAPSHOT_MS = 250;
const MAX_ALERTS = 50;
const html = (): Buffer => readFileSync(join(__dirname, '..', 'public', 'index.html'));

interface Metrics {
  pub: number;
  aggregator: number;
  anomaly: number;
  uiFeed: number;
  p50: number;
  p99: number;
  depth: Record<Role, number>;
  rate: number;
  slow: boolean;
}

export async function runUi(): Promise<void> {
  const { ch, conn } = await connect();
  const depthCh = await conn.createChannel(); // checkQueue errors close their channel, so keep them off the consuming one

  const positions = new Map<number, Ping>();
  const dirty = new Set<number>();
  let zones: number[] = [];
  type AlertMsg = Extract<OutMsg, { k: 'alert' }>;
  let alerts: AlertMsg[] = []; // recent, for new clients
  let pending: AlertMsg[] = []; // not yet pushed
  const m: Metrics = {
    pub: 0, aggregator: 0, anomaly: 0, uiFeed: 0, p50: 0, p99: 0,
    depth: { aggregator: 0, anomaly: 0, 'ui-feed': 0 }, rate: 1000, slow: false,
  };
  const seen: Record<string, number> = {}; // last result time per kind; a dead role must not show frozen numbers
  const STALE_MS = 3000;
  let uiCount = 0;
  let uiLast = Date.now();

  // ui-feed shard queues: latest position per vehicle
  await ch.prefetch(200);
  for (let s = 0; s < SHARDS; s++) {
    await ch.consume(pingQueue('ui-feed', s), (msg) => {
      if (!msg) return;
      let p: Ping;
      try {
        const raw: unknown = JSON.parse(msg.content.toString());
        if (!isPing(raw)) throw new Error('not a ping');
        p = raw;
      } catch (e) {
        console.error('[ui] dropping malformed ping', e); // ack: redelivery would crash-loop on a poison message
        ch.ack(msg);
        return;
      }
      const prev = positions.get(p.i);
      if (!prev || prev.ts <= p.ts) {
        positions.set(p.i, p);
        dirty.add(p.i);
      }
      uiCount++;
      ch.ack(msg);
    });
  }
  // results from the other roles
  await ch.consume(
    Q_OUT,
    (msg) => {
      if (!msg) return;
      let o: OutMsg;
      try {
        const raw: unknown = JSON.parse(msg.content.toString());
        if (!isOutMsg(raw)) throw new Error('not a result message');
        o = raw as OutMsg;
      } catch (e) {
        console.error('[ui] dropping malformed result', e);
        return;
      }
      seen[o.k] = Date.now();
      if (o.k === 'pub') m.pub = o.perSec;
      else if (o.k === 'agg') {
        m.aggregator = o.perSec; m.p50 = o.p50; m.p99 = o.p99; zones = o.zones;
      } else if (o.k === 'rate') m.anomaly = o.perSec;
      else {
        alerts.push(o);
        pending.push(o);
      }
      if (alerts.length > MAX_ALERTS) alerts = alerts.slice(-MAX_ALERTS);
    },
    { noAck: true },
  );

  setInterval(() => {
    void (async () => {
      for (const role of ROLES) {
        let sum = 0;
        for (let s = 0; s < SHARDS; s++) sum += (await depthCh.checkQueue(pingQueue(role, s))).messageCount;
        m.depth[role] = sum;
      }
    })().catch((e: unknown) => {
      console.error('[ui] depth poll failed', e);
      process.exit(1);
    });
  }, 500).unref();

  const clients = new Set<ServerResponse>();
  const snapshot = (full: boolean, newAlerts: AlertMsg[]): string => {
    const ids = full ? [...positions.keys()] : [...dirty];
    const now = Date.now();
    m.uiFeed = Math.round((uiCount * 1000) / Math.max(1, now - uiLast));
    return JSON.stringify({
      ts: now,
      full,
      n: VEHICLES,
      v: ids.map((i) => {
        const p = positions.get(i);
        return p ? [i, +p.x.toFixed(2), +p.y.toFixed(2), Math.round(p.v)] : [i, 0, 0, 0];
      }),
      zones,
      m,
      stale: {
        pub: now - (seen['pub'] ?? 0) > STALE_MS,
        agg: now - (seen['agg'] ?? 0) > STALE_MS,
        anomaly: now - (seen['rate'] ?? 0) > STALE_MS,
      },
      alerts: newAlerts,
    });
  };
  setInterval(() => {
    if (clients.size > 0) {
      const body = snapshot(false, pending);
      for (const c of clients) {
        if (c.writableNeedDrain) c.destroy(); // reader stopped reading: drop it, EventSource reconnects with a full snapshot
        else c.write(`data: ${body}\n\n`);
      }
    }
    pending = [];
    dirty.clear();
    uiCount = 0;
    uiLast = Date.now();
  }, SNAPSHOT_MS).unref();

  const port = Number(process.env['PORT'] ?? 4201);
  createServer((req, res) => {
    const url = new URL(req.url ?? '/', 'http://x');
    if (req.method === 'GET' && url.pathname === '/') {
      res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' }).end(html());
    } else if (req.method === 'GET' && url.pathname === '/api/sse') {
      res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' });
      res.write(`data: ${snapshot(true, alerts)}\n\n`);
      clients.add(res);
      req.on('close', () => clients.delete(res));
    } else if (req.method === 'PUT' && url.pathname === '/api/control') {
      let body = '';
      req.on('data', (d: Buffer) => {
        body += d.toString();
        if (body.length > 1024) req.destroy();
      });
      req.on('end', () => {
        try {
          const c: Control = parseControl(JSON.parse(body));
          if (c.rate !== undefined) m.rate = Math.min(20_000, Math.max(100, c.rate));
          if (c.slow !== undefined) m.slow = c.slow;
          ch.publish(EX_CONTROL, '', Buffer.from(JSON.stringify(c)));
          res.writeHead(204).end();
        } catch {
          res.writeHead(400).end('bad json');
        }
      });
    } else {
      res.writeHead(404).end();
    }
  }).listen(port, '127.0.0.1', () => console.log(`[ui] http://127.0.0.1:${port}/`));
}
