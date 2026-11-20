// Waiting-room rooms: translates waiting-room facts -> Socket.io rooms. No business logic, and no
// admission token (this service has no secret; api-gateway mints/verifies tokens).

import { ConnectedSocket, MessageBody, SubscribeMessage, WebSocketGateway, WebSocketServer } from '@nestjs/websockets';
import type { Server, Socket } from 'socket.io';

// Same charset as api-gateway's ParseSafeIdPipe (SAFE_ID).
const SAFE_ID = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

export type SubscribeAck = { ok: true } | { error: 'invalid id' };

function isSafeId(id: unknown): id is string {
  return typeof id === 'string' && SAFE_ID.test(id);
}

@WebSocketGateway({ cors: { origin: '*' } })
export class QueueGateway {
  @WebSocketServer()
  server!: Server;

  @SubscribeMessage('queue:subscribe')
  async subscribeQueue(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { performanceId: string },
  ): Promise<SubscribeAck> {
    if (!isSafeId(body?.performanceId)) return { error: 'invalid id' };
    await client.join(`queue:${body.performanceId}`);
    return { ok: true };
  }

  /** ticketId is a bearer capability: it only ever appears in a room name, never in a log line. */
  @SubscribeMessage('ticket:subscribe')
  async subscribeTicket(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { ticketId: string },
  ): Promise<SubscribeAck> {
    if (!isSafeId(body?.ticketId)) return { error: 'invalid id' };
    await client.join(`ticket:${body.ticketId}`);
    return { ok: true };
  }

  /** Called by WaitingRoomPushController, never directly by a client. */
  emitToRoom(room: string, event: string, payload: unknown): void {
    this.server.to(room).emit(event, payload);
  }
}
