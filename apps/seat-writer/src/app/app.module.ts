import { Module } from '@nestjs/common';
import { HealthController } from './health.controller.js';
import { WriterService } from './writer.service.js';

@Module({
  controllers: [HealthController],
  providers: [WriterService],
})
export class AppModule {}
