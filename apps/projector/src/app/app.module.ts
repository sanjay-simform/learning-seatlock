import { Module } from '@nestjs/common';
import { HealthController } from './health.controller.js';
import { ProjectionController } from './projection.controller.js';

@Module({
  controllers: [HealthController, ProjectionController],
})
export class AppModule {}
