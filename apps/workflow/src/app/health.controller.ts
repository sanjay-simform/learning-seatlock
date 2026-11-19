import { Controller, Get, Inject, Param } from '@nestjs/common';
import { pspSingleton } from './psp/psp.js';
import { SagaHost } from './saga/saga-host.js';
import { stats } from './stats.js';

@Controller()
export class HealthController {
  constructor(@Inject(SagaHost) private readonly saga: SagaHost) {}

  @Get('health')
  health() {
    return { status: 'ok', timersArmed: stats.timersArmed, psp: pspSingleton.totals(), saga: this.saga.status() };
  }

  // Test inspection of the mock PSP's recorded state.
  @Get('psp/:paymentId')
  psp(@Param('paymentId') paymentId: string) {
    return pspSingleton.snapshot(paymentId);
  }
}
