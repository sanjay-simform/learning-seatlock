import { Module, type DynamicModule } from '@nestjs/common';
import { HealthController } from './health.controller.js';
import { SagaHost } from './saga/saga-host.js';
import { WaitingRoomHost } from './waiting-room/waiting-room-host.js';

@Module({})
export class AppModule {
  /** The saga and waiting-room hosts are built (and its consumer started) in main.ts; Nest only exposes them to /health. */
  static register(host: SagaHost, waitingRoom: WaitingRoomHost): DynamicModule {
    return {
      module: AppModule,
      controllers: [HealthController],
      providers: [
        { provide: SagaHost, useValue: host },
        { provide: WaitingRoomHost, useValue: waitingRoom },
      ],
    };
  }
}
