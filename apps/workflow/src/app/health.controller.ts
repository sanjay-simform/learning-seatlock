import { Controller, Get, Param } from '@nestjs/common';
import { pspSingleton } from './psp/psp.js';
import { stats } from './stats.js';

@Controller()
export class HealthController {
  @Get('health')
  health() {
    return { status: 'ok', timersArmed: stats.timersArmed, psp: pspSingleton.totals() };
  }

  // Test inspection of the mock PSP's recorded state.
  @Get('psp/:paymentId')
  psp(@Param('paymentId') paymentId: string) {
    return pspSingleton.snapshot(paymentId);
  }
}
