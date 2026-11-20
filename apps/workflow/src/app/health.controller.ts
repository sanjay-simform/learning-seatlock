import { Controller, Get, Inject, Param } from '@nestjs/common';
import { pspSingleton } from './psp/psp.js';
import { SagaHost } from './saga/saga-host.js';
import { WaitingRoomHost } from './waiting-room/waiting-room-host.js';
import { stats } from './stats.js';

@Controller()
export class HealthController {
  constructor(@Inject(SagaHost) private readonly saga: SagaHost,
    @Inject(WaitingRoomHost) private readonly waitingRoom: WaitingRoomHost,
  ) {}

  @Get('health')
  health() {
    return { status: 'ok', timersArmed: stats.timersArmed, psp: pspSingleton.totals(), saga: this.saga.status(), waitingRoom: this.waitingRoom.status() };
  }

  // Test inspection of the mock PSP's recorded state.
  @Get('psp/:paymentId')
  psp(@Param('paymentId') paymentId: string) {
    return pspSingleton.snapshot(paymentId);
  }
}
