// Translates events -> rooms. No business logic lives here (see
// .claude/rules/architecture.md's service boundary table — this is the most
// likely place for that rule to drift, so keep it that way).

import { Logger } from '@nestjs/common';
import {
  ConnectedSocket,
  MessageBody,
  OnGatewayConnection,
  SubscribeMessage,
  WebSocketGateway,
  WebSocketServer,
} from '@nestjs/websockets';
import type { Server, Socket } from 'socket.io';
import { createRedisClient, seatMapRedisKey } from '@seatlock/messaging';
import { parseSeatMapHash, type SeatMapRow } from '@seatlock/seat-map-codec';

/** A delta may omit section/priceTierId -- a hold only changes status/holdId,
 *  and the client already has the rest from the snapshot or an earlier seed
 *  delta. Full rows (from a seed) satisfy this shape too. */
export type SeatMapDelta = Pick<SeatMapRow, 'seatId' | 'status' | 'holdId'> &
  Partial<Pick<SeatMapRow, 'section' | 'priceTierId'>>;

function roomFor(performanceId: string): string {
  return `perf:${performanceId}`;
}

@WebSocketGateway({ cors: { origin: '*' } })
export class SeatMapGateway implements OnGatewayConnection {
  private readonly logger = new Logger(SeatMapGateway.name);
  private readonly redis = createRedisClient();

  @WebSocketServer()
  server!: Server;

  handleConnection(client: Socket): void {
    this.logger.debug(`client connected: ${client.id}`);
  }

  /** A client joins a performance's room and immediately gets the full current
   *  seat map -- state resync, not just future deltas. This is what makes a
   *  reconnect (or a tab opened after the onsale started) show correct state
   *  instead of nothing until the next hold happens. */
  @SubscribeMessage('subscribe:performance')
  async subscribe(
    @ConnectedSocket() client: Socket,
    @MessageBody() body: { performanceId: string },
  ): Promise<void> {
    await client.join(roomFor(body.performanceId));
    const hash = await this.redis.hgetall(seatMapRedisKey(body.performanceId));
    client.emit('seatmap:snapshot', {
      performanceId: body.performanceId,
      seats: Object.values(parseSeatMapHash(hash)),
    });
  }

  /** Called by RealtimeProjectionController, never directly by a client. */
  pushDelta(performanceId: string, seats: readonly SeatMapDelta[]): void {
    this.server.to(roomFor(performanceId)).emit('seatmap:delta', { performanceId, seats });
  }
}
