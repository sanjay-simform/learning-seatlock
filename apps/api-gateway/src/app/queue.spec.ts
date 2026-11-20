import 'reflect-metadata';
import { NotFoundException, UnauthorizedException } from '@nestjs/common';
import { of } from 'rxjs';
import { describe, expect, it } from 'vitest';
import { decodeWaitingRoomCommand } from '@seatlock/waiting-room-codec';
import { WAITING_ROOM_COMMANDS_TOPIC, DEV_PARTITION_COUNT, partitionForKey, unpackEnvelope } from '@seatlock/messaging';
import { signAdmissionToken, type AdmissionGate } from './admission-token.js';
import { CommandProducerService } from './command-producer.service.js';
import { QueueController } from './queue.controller.js';
import type { QueueQueryService, TicketView } from './queue-query.service.js';
import { SeatmapQueryService } from './seatmap-query.service.js';
import { SeatsController } from './seats.controller.js';

interface Emitted { topic: string; msg: { key: string; value: Buffer; partition: number } }
function fakeProducer() {
  const emitted: Emitted[] = [];
  const client = { emit: (topic: string, msg: Emitted['msg']) => { emitted.push({ topic, msg }); return of(undefined); } };
  return { emitted, svc: new CommandProducerService(client as never) };
}
const S = 's'.repeat(32);

describe('sendWaitingRoomCommand', () => {
  it('produces to the waiting-room commands topic on partitionForKey(performanceId)', async () => {
    const { emitted, svc } = fakeProducer();
    await svc.sendWaitingRoomCommand({ type: 'LeaveQueue', performanceId: 'perf-3', ticketId: 't' }, { correlationId: 'c', causationId: 'c' });
    expect(emitted[0]?.topic).toBe(WAITING_ROOM_COMMANDS_TOPIC);
    expect(emitted[0]?.msg.key).toBe('perf-3');
    expect(emitted[0]?.msg.partition).toBe(partitionForKey('perf-3', DEV_PARTITION_COUNT));
  });
});

describe('QueueController', () => {
  const mk = (view: TicketView | undefined) => {
    const { emitted, svc } = fakeProducer();
    const q = { getTicket: async () => view } as unknown as QueueQueryService;
    return { emitted, c: new QueueController(svc, q, { enabled: true, secret: S }) };
  };
  it('POST sends exactly one JoinQueue with a server-minted ticketId', async () => {
    const { c, emitted } = mk(undefined);
    const res = await c.join('perf-1');
    expect(emitted).toHaveLength(1);
    expect(res.ticketId).toBeTruthy();
    expect(res.correlationId).toBeTruthy();
    expect(decodeWaitingRoomCommand(unpackEnvelope(emitted[0]!.msg.value))).toMatchObject({
      type: 'JoinQueue', performanceId: 'perf-1', ticketId: res.ticketId,
    });
  });
  it('DELETE sends LeaveQueue', async () => {
    const { c, emitted } = mk(undefined);
    await c.leave('perf-1', 't9');
    expect(decodeWaitingRoomCommand(unpackEnvelope(emitted[0]!.msg.value))).toEqual({ type: 'LeaveQueue', performanceId: 'perf-1', ticketId: 't9' });
  });
  it('GET unknown -> 404', async () => {
    await expect(mk(undefined).c.status('perf-1', 't')).rejects.toBeInstanceOf(NotFoundException);
  });
  it('GET WAITING -> position, no token', async () => {
    const res = await mk({ status: 'WAITING', position: 3 }).c.status('perf-1', 't');
    expect(res).toEqual({ ticketId: 't', status: 'WAITING', position: 3 });
  });
  it('GET WAITING with null rank omits position', async () => {
    expect(await mk({ status: 'WAITING' }).c.status('perf-1', 't')).toEqual({ ticketId: 't', status: 'WAITING' });
  });
  it('GET ADMITTED unexpired -> token; expired -> none', async () => {
    const until = Date.now() + 60_000;
    const ok = await mk({ status: 'ADMITTED', admittedUntilMs: until }).c.status('perf-1', 't');
    expect(ok).toMatchObject({ status: 'ADMITTED', admittedUntilMs: until, admissionToken: signAdmissionToken(S, 'perf-1', 't', until) });
    expect(ok.position).toBeUndefined();
    const old = await mk({ status: 'ADMITTED', admittedUntilMs: Date.now() - 1 }).c.status('perf-1', 't');
    expect(old.admissionToken).toBeUndefined();
  });
  it('GET LEFT/EXPIRED -> no token', async () => {
    for (const status of ['LEFT', 'EXPIRED']) {
      const res = await mk({ status, admittedUntilMs: Date.now() + 60_000 }).c.status('perf-1', 't');
      expect(res.admissionToken).toBeUndefined();
    }
  });
});

describe('holds gate', () => {
  const hold = (gate: { enabled: boolean; secret?: string }, token?: string, perf = 'perf-1') => {
    const { emitted, svc } = fakeProducer();
    const c = new SeatsController(svc, {} as SeatmapQueryService, gate as AdmissionGate);
    return { emitted, p: c.holdSeats(perf, { seatIds: ['A-1'] }, undefined, token) };
  };
  it('gate off -> no header needed', async () => {
    const { p, emitted } = hold({ enabled: false });
    expect((await p).accepted).toBe(true);
    expect(emitted).toHaveLength(1);
  });
  it('gate on: valid token -> 202', async () => {
    const t = signAdmissionToken(S, 'perf-1', 't1', Date.now() + 60_000);
    const { p, emitted } = hold({ enabled: true, secret: S }, t);
    expect((await p).accepted).toBe(true);
    expect(emitted).toHaveLength(1);
  });
  it('gate on: missing/garbage/expired/other-performance -> 401, nothing sent', async () => {
    const good = signAdmissionToken(S, 'perf-1', 't1', Date.now() + 60_000);
    const expired = signAdmissionToken(S, 'perf-1', 't1', Date.now() - 1);
    for (const [t, perf] of [[undefined, 'perf-1'], ['', 'perf-1'], ['garbage', 'perf-1'], [expired, 'perf-1'], [good, 'perf-2']] as const) {
      const { p, emitted } = hold({ enabled: true, secret: S }, t, perf);
      await expect(p).rejects.toBeInstanceOf(UnauthorizedException);
      expect(emitted).toHaveLength(0);
    }
  });
});
