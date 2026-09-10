import { Module } from '@nestjs/common';
import { HealthController } from './health.controller.js';
import { RealtimeProjectionController } from './realtime-projection.controller.js';
import { SeatMapGateway } from './seat-map.gateway.js';

@Module({
  controllers: [HealthController, RealtimeProjectionController],
  providers: [SeatMapGateway],
})
export class AppModule {}
