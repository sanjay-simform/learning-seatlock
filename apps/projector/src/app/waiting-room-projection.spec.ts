// Runs the projection's Lua guard against LIVE Redis (Compose infra, like the rest of the projector
// tests): a JS fake would only test a JS port of the script, not the script. Each test uses a
// unique performanceId and deletes its keys.
import { randomUUID } from 'node:crypto';
import { afterAll, afterEach, describe, expect, it } from 'vitest';
import { encodeWaitingRoomEvent } from '@seatlock/waiting-room-codec';
import type { WaitingRoomEvent } from '@seatlock/domain';
import type { Message } from '@seatlock/messaging';
import { createRedisClient, waitingRoomQueueKey, waitingRoomTicketKey } from '@seatlock/messaging';
import { createWaitingRoomProjectionHandler } from './waiting-room-projection.js';

const redis = createRedisClient();
const handle = createWaitingRoomProjectionHandler(redis);
const meta = { correlationId: 'c', causationId: 'c' };
const perfs: string[] = [];

function perf(): string {
  const p = `p-${randomUUID()}`;
  perfs.push(p);
  return p;
}
const msg = (e: WaitingRoomEvent) =>
  ({ value: Buffer.from(encodeWaitingRoomEvent(e, meta).bytes), offset: 0 }) as unknown as Message;

async function apply(events: WaitingRoomEvent[], dup = false) {
  for (const e of events) {
    await handle(msg(e));
    if (dup) await handle(msg(e));
  }
}
async function state(p: string, t = 't1') {
  return { queue: (await redis.zrangebyscore(waitingRoomQueueKey(p), '-inf', '+inf')), ticket: await redis.hgetall(waitingRoomTicketKey(p, t)) };
}

afterEach(async () => {
  for (const p of perfs.splice(0)) {
    await redis.del(waitingRoomQueueKey(p), waitingRoomTicketKey(p, 't1'), waitingRoomTicketKey(p, 't2'));
  }
});
afterAll(() => {
  redis.disconnect();
});

const ev = (p: string) => ({
  joined: { type: 'QueueJoined', performanceId: p, ticketId: 't1', seq: 3, joinedAtMs: 1000 } as WaitingRoomEvent,
  admitted: { type: 'TicketAdmitted', performanceId: p, ticketId: 't1', seq: 3, admittedUntilMs: 9000 } as WaitingRoomEvent,
  left: { type: 'TicketLeft', performanceId: p, ticketId: 't1' } as WaitingRoomEvent,
  expired: { type: 'AdmissionExpired', performanceId: p, ticketId: 't1' } as WaitingRoomEvent,
});

describe('waiting-room projection (live Redis)', () => {
  it('joined -> WAITING in queue', async () => {
    const p = perf();
    await apply([ev(p).joined]);
    expect(await state(p)).toEqual({ queue: ['t1'], ticket: { status: 'WAITING', seq: '3', joinedAtMs: '1000' } });
    expect(await redis.zscore(waitingRoomQueueKey(p), 't1')).toBe('3');
  });

  it('admitted -> ADMITTED, out of queue', async () => {
    const p = perf();
    await apply([ev(p).joined, ev(p).admitted]);
    expect(await state(p)).toEqual({ queue: [], ticket: { status: 'ADMITTED', seq: '3', joinedAtMs: '1000', admittedUntilMs: '9000' } });
  });

  it('left (from WAITING) and expired (from ADMITTED)', async () => {
    const p = perf();
    await apply([ev(p).joined, ev(p).left]);
    expect((await state(p)).ticket['status']).toBe('LEFT');
    expect((await state(p)).queue).toEqual([]);
    const q = perf();
    await apply([ev(q).joined, ev(q).admitted, ev(q).expired]);
    expect((await state(q)).ticket['status']).toBe('EXPIRED');
  });

  it.each(['joined', 'admitted', 'left', 'expired'] as const)('duplicate delivery of %s is harmless', async (k) => {
    const p = perf();
    const e = ev(p);
    const seqs: Record<typeof k, WaitingRoomEvent[]> = {
      joined: [e.joined],
      admitted: [e.joined, e.admitted],
      left: [e.joined, e.left],
      expired: [e.joined, e.admitted, e.expired],
    };
    await apply(seqs[k]);
    const once = await state(p);
    await apply(seqs[k], true);
    expect(await state(p)).toEqual(once);
  });

  it('admitted before joined: stays ADMITTED, never re-queued', async () => {
    const p = perf();
    await apply([ev(p).admitted, ev(p).joined]);
    const s = await state(p);
    expect(s.ticket['status']).toBe('ADMITTED');
    expect(s.queue).toEqual([]);
  });

  it('left then stale admitted/joined: stays LEFT', async () => {
    const p = perf();
    await apply([ev(p).joined, ev(p).left, ev(p).admitted, ev(p).joined]);
    const s = await state(p);
    expect(s.ticket['status']).toBe('LEFT');
    expect(s.queue).toEqual([]);
  });

  it('expired then stale joined/admitted/left: stays EXPIRED', async () => {
    const p = perf();
    await apply([ev(p).joined, ev(p).admitted, ev(p).expired, ev(p).joined, ev(p).admitted, ev(p).left]);
    const s = await state(p);
    expect(s.ticket['status']).toBe('EXPIRED');
    expect(s.queue).toEqual([]);
  });

  it('replay of the whole log from zero converges to the same state', async () => {
    const p = perf();
    const e = ev(p);
    const log = [e.joined, e.admitted, e.expired];
    await apply(log);
    const first = await state(p);
    await apply(log);
    expect(await state(p)).toEqual(first);
  });

  it('undecodable known fact is fatal', async () => {
    // a garbage (non-envelope) value must reject, not be skipped
    await expect(handle({ value: Buffer.from([0xff, 0xff, 0xff]), offset: 0 } as unknown as Message)).rejects.toThrow();
  });
});
