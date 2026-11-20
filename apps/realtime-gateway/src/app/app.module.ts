import { Module } from '@nestjs/common';
import { HealthController } from './health.controller.js';
import { RealtimeProjectionController } from './realtime-projection.controller.js';
import { QueueGateway } from './queue.gateway.js';
import { WaitingRoomPushController } from './waiting-room-push.controller.js';
import { SeatMapGateway } from './seat-map.gateway.js';

@Module({
  controllers: [HealthController, RealtimeProjectionController, WaitingRoomPushController],
  providers: [SeatMapGateway, QueueGateway],
})
export class AppModule {}
