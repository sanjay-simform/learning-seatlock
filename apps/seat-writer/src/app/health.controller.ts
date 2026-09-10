import { Controller, Get } from '@nestjs/common';
import { WriterService } from './writer.service.js';

@Controller('health')
export class HealthController {
  constructor(private readonly writer: WriterService) {}

  @Get()
  health() {
    return { status: 'ok', ...this.writer.status() };
  }
}
