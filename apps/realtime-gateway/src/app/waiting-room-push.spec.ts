import 'reflect-metadata';
import { describe, expect, it } from 'vitest';
import type { Socket } from 'socket.io';
import { encodeEvent } from '@seatlock/seat-map-codec';
import { encodeWaitingRoomEvent, type decodeWaitingRoomEvent } from '@seatlock/waiting-room-codec';

type WaitingRoomEvent = NonNullable<ReturnType<typeof decodeWaitingRoomEvent>>;
import { QueueGateway } from './queue.gateway.js';
import { WaitingRoomPushController } from './waiting-room-push.controller.js';

interface Emit {
  room: string;
  event: string;
  payload: unknown;
}

function fakeGateway(): { gateway: QueueGateway; emits: Emit[] } {
  const emits: Emit[] = [];
  const gateway = new QueueGateway();
  gateway.server = {
    to: (room: string) => ({ emit: (event: string, payload: unknown) => void emits.push({ room, event, payload }) }),
  } as unknown as QueueGateway['server'];
  return { gateway, emits };
}

async function push(event: WaitingRoomEvent): Promise<Emit[]> {
  const { gateway, emits } = fakeGateway();
  const bytes = Buffer.from(encodeWaitingRoomEvent(event, { correlationId: 'c1', causationId: 'x1' }).bytes);
  await new WaitingRoomPushController(gateway).handleEvent(bytes);
  return emits;
}

describe('WaitingRoomPushController', () => {
  it('TicketAdmitted -> queue.progress to the performance room + queue.admitted to the ticket room', async () => {
    const emits = await push({ type: 'TicketAdmitted', performanceId: 'p1', ticketId: 't1', seq: 7, admittedUntilMs: 99 });
    expect(emits).toEqual([
      { room: 'queue:p1', event: 'queue.progress', payload: { performanceId: 'p1', admittedSeq: 7 } },
      { room: 'ticket:t1', event: 'queue.admitted', payload: { performanceId: 'p1', ticketId: 't1', admittedUntilMs: 99 } },
    ]);
  });

  it('AdmissionExpired -> queue.expired to the ticket room', async () => {
    expect(await push({ type: 'AdmissionExpired', performanceId: 'p1', ticketId: 't1' })).toEqual([
      { room: 'ticket:t1', event: 'queue.expired', payload: { performanceId: 'p1', ticketId: 't1' } },
    ]);
  });

  it('QueueJoined and TicketLeft push nothing', async () => {
    expect(await push({ type: 'QueueJoined', performanceId: 'p1', ticketId: 't1', seq: 1, joinedAtMs: 5 })).toEqual([]);
    expect(await push({ type: 'TicketLeft', performanceId: 'p1', ticketId: 't1' })).toEqual([]);
  });

  it('unknown envelope type pushes nothing', async () => {
    const { gateway, emits } = fakeGateway();
    // a seat-map envelope is an unknown type to the waiting-room codec (forward compat)
    const bytes = Buffer.from(
      encodeEvent({ type: 'PerformanceCancelled', performanceId: 'p1', seatIds: ['A-1'] }, { correlationId: 'c', causationId: 'x' }).bytes,
    );
    await new WaitingRoomPushController(gateway).handleEvent(bytes);
    expect(emits).toEqual([]);
  });
});

function fakeClient(): { client: Socket; joined: string[] } {
  const joined: string[] = [];
  const client = { join: (room: string) => void joined.push(room) } as unknown as Socket;
  return { client, joined };
}

describe('QueueGateway subscribe', () => {
  it('queue:subscribe / ticket:subscribe join the rooms for a safe id', async () => {
    const { gateway } = fakeGateway();
    const { client, joined } = fakeClient();
    expect(await gateway.subscribeQueue(client, { performanceId: 'perf_1-a' })).toEqual({ ok: true });
    expect(await gateway.subscribeTicket(client, { ticketId: 'T1' })).toEqual({ ok: true });
    expect(joined).toEqual(['queue:perf_1-a', 'ticket:T1']);
  });

  it.each([['bad charset', 'a b'], ['colon', 'a:b'], ['empty', ''], ['65 chars', 'a'.repeat(65)], ['leading dash', '-a'], ['non-string', 5 as unknown as string]])(
    'rejects %s without joining',
    async (_n, id) => {
      const { gateway } = fakeGateway();
      const { client, joined } = fakeClient();
      expect(await gateway.subscribeQueue(client, { performanceId: id })).toEqual({ error: 'invalid id' });
      expect(await gateway.subscribeTicket(client, { ticketId: id })).toEqual({ error: 'invalid id' });
      expect(joined).toEqual([]);
    },
  );

  it('accepts a 64-char id', async () => {
    const { gateway } = fakeGateway();
    const { client, joined } = fakeClient();
    await gateway.subscribeQueue(client, { performanceId: 'a'.repeat(64) });
    expect(joined).toEqual([`queue:${'a'.repeat(64)}`]);
  });
});
