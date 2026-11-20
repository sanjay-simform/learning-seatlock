import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { WaitingRoomEvent, WaitingRoomInput } from '@seatlock/domain';
import { encodeWaitingRoomCommand } from '@seatlock/waiting-room-codec';
import type { Message } from '@seatlock/messaging';
import type { AdmitTickInput, WaitingRoomPorts } from './ports.js';
import { WaitingRoomHost } from './waiting-room-host.js';

const P = 3;
const meta = { correlationId: 'corr', causationId: 'cause' };
const opts = { capacity: 2, batchSize: 5, admissionTtlMs: 60_000, tickMs: 1000 };

const joined = (ticketId: string, seq: number): WaitingRoomEvent => ({ type: 'QueueJoined', performanceId: 'perf', ticketId, seq, joinedAtMs: 1 });

function fakePorts(log: WaitingRoomEvent[] = []) {
  const appends: [number, readonly WaitingRoomEvent[]][] = [];
  const ticks: [AdmitTickInput, number][] = [];
  const state = { replayError: undefined as Error | undefined, sendError: undefined as Error | undefined };
  const ports: WaitingRoomPorts = {
    replayLog: async (_p, onEvent) => {
      log.forEach(onEvent);
      if (state.replayError) throw state.replayError;
    },
    appendEvents: async (p, events) => void appends.push([p, events]),
    sendTick: async (t, p) => {
      ticks.push([t, p]);
      if (state.sendError) throw state.sendError;
    },
  };
  return { ports, appends, ticks, state };
}

const msg = (input: WaitingRoomInput, partition = P) =>
  ({ topic: 'wr-cmds', partition, offset: 0, value: Buffer.from(encodeWaitingRoomCommand(input, meta).bytes) }) as unknown as Message;
const join = (ticketId: string): WaitingRoomInput => ({ type: 'JoinQueue', performanceId: 'perf', ticketId, nowMs: 1 });
const tickInput: WaitingRoomInput = { type: 'AdmitTick', performanceId: 'perf', nowMs: 10, capacity: 2, batchSize: 5, admissionTtlMs: 60_000 };

describe('WaitingRoomHost', () => {
  it('restore folds replayed facts (join of a replayed ticket is a duplicate)', async () => {
    const f = fakePorts([joined('t1', 1)]);
    const host = new WaitingRoomHost(f.ports, opts);
    await host.restorePartition(P);
    expect(host.status()).toEqual({ readyPartitions: [P], tickets: { WAITING: 1 } });
    await host.handleMessage(msg(join('t1')));
    expect(f.appends).toEqual([]);
  });

  it('join appends QueueJoined to the message partition; duplicate appends nothing', async () => {
    const f = fakePorts();
    const host = new WaitingRoomHost(f.ports, opts);
    await host.restorePartition(P);
    await host.handleMessage(msg(join('t1')));
    await host.handleMessage(msg(join('t1')));
    expect(f.appends).toEqual([[P, [joined('t1', 1)]]]);
  });

  it('AdmitTick admits per its own capacity/batch/ttl', async () => {
    const f = fakePorts([joined('t1', 1), joined('t2', 2), joined('t3', 3)]);
    const host = new WaitingRoomHost(f.ports, opts);
    await host.restorePartition(P);
    await host.handleMessage(msg(tickInput));
    const events = f.appends.flatMap(([, e]) => e);
    expect(events.map((e) => e.type)).toEqual(['TicketAdmitted', 'TicketAdmitted']);
    expect(host.status().tickets).toEqual({ ADMITTED: 2, WAITING: 1 });
  });

  it('AdmitTick stamps admission with max(tick.nowMs, Date.now())', async () => {
    vi.useFakeTimers();
    try {
      vi.setSystemTime(1_000_000);
      const f = fakePorts([joined('t1', 1), joined('t2', 2)]);
      const host = new WaitingRoomHost(f.ports, { ...opts, capacity: 1 });
      await host.restorePartition(P);
      await host.handleMessage(msg({ ...tickInput, nowMs: 10, capacity: 1 }));
      const stale = f.appends.flatMap(([, e]) => e).find((e) => e.type === 'TicketAdmitted');
      expect(stale).toMatchObject({ ticketId: 't1', admittedUntilMs: 1_000_000 + 60_000 });

      const f2 = fakePorts([joined('t1', 1)]);
      const host2 = new WaitingRoomHost(f2.ports, opts);
      await host2.restorePartition(P);
      await host2.handleMessage(msg({ ...tickInput, nowMs: 5_000_000 }));
      const future = f2.appends.flatMap(([, e]) => e).find((e) => e.type === 'TicketAdmitted');
      expect(future).toMatchObject({ admittedUntilMs: 5_000_000 + 60_000 });
    } finally {
      vi.useRealTimers();
    }
  });

  it('message on an unrestored partition throws', async () => {
    const host = new WaitingRoomHost(fakePorts().ports, opts);
    await expect(host.handleMessage(msg(join('t1')))).rejects.toThrow(/not restored/);
  });

  it('revoke drops state', async () => {
    const host = new WaitingRoomHost(fakePorts([joined('t1', 1)]).ports, opts);
    await host.restorePartition(P);
    host.onPartitionsRevoked([P]);
    expect(host.status()).toEqual({ readyPartitions: [], tickets: {} });
  });

  it('a rejecting replay fails restore and leaves the partition unowned', async () => {
    const f = fakePorts();
    f.state.replayError = new Error('undecodable');
    const host = new WaitingRoomHost(f.ports, opts);
    await expect(host.restorePartition(P)).rejects.toThrow('undecodable');
    expect(host.status().readyPartitions).toEqual([]);
  });

  describe('tick loop', () => {
    beforeEach(() => {
      vi.useFakeTimers();
      vi.setSystemTime(5_000);
    });
    afterEach(() => vi.useRealTimers());

    it('sends one tick per active performance per interval, at most one in flight, cleared when handled', async () => {
      const f = fakePorts([joined('t1', 1)]);
      const host = new WaitingRoomHost(f.ports, opts);
      await host.restorePartition(P);
      host.startTicking();
      await vi.advanceTimersByTimeAsync(1000);
      expect(f.ticks).toEqual([[{ type: 'AdmitTick', performanceId: 'perf', nowMs: 6_000, capacity: 2, batchSize: 5, admissionTtlMs: 60_000 }, P]]);
      await vi.advanceTimersByTimeAsync(3000); // overlapping fires: still in flight
      expect(f.ticks).toHaveLength(1);
      await host.handleMessage(msg(tickInput));
      await vi.advanceTimersByTimeAsync(1000);
      expect(f.ticks).toHaveLength(2);
      host.stopTicking();
      await vi.advanceTimersByTimeAsync(5000);
      expect(f.ticks).toHaveLength(2);
    });

    it('no tick for a performance with no active tickets', async () => {
      const f = fakePorts();
      const host = new WaitingRoomHost(f.ports, opts);
      await host.restorePartition(P);
      host.startTicking();
      await vi.advanceTimersByTimeAsync(2000);
      host.stopTicking();
      expect(f.ticks).toEqual([]);
    });

    it('a failed sendTick clears in-flight and is retried next interval', async () => {
      const f = fakePorts([joined('t1', 1)]);
      f.state.sendError = new Error('produce failed');
      const host = new WaitingRoomHost(f.ports, opts);
      await host.restorePartition(P);
      host.startTicking();
      await vi.advanceTimersByTimeAsync(2000);
      host.stopTicking();
      expect(f.ticks).toHaveLength(2);
    });

    it('revoke clears in-flight so a re-restored partition ticks again', async () => {
      const f = fakePorts([joined('t1', 1)]);
      const host = new WaitingRoomHost(f.ports, opts);
      await host.restorePartition(P);
      host.startTicking();
      await vi.advanceTimersByTimeAsync(1000);
      host.onPartitionsRevoked([P]);
      await host.restorePartition(P);
      await vi.advanceTimersByTimeAsync(1000);
      host.stopTicking();
      expect(f.ticks).toHaveLength(2);
    });
  });
});
