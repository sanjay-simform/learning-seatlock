import { Controller, Get } from '@nestjs/common';
import { stats } from './stats.js';

@Controller('health')
export class HealthController {
  @Get()
  health() {
    return { status: 'ok', timersArmed: stats.timersArmed };
  }
}
