import { Module, type DynamicModule } from '@nestjs/common';
import { HealthController } from './health.controller.js';
import { SagaHost } from './saga/saga-host.js';

@Module({})
export class AppModule {
  /** The saga host is built (and its consumer started) in main.ts; Nest only exposes it to /health. */
  static register(host: SagaHost): DynamicModule {
    return { module: AppModule, controllers: [HealthController], providers: [{ provide: SagaHost, useValue: host }] };
  }
}
