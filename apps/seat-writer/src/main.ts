// seat-writer's real work starts in WriterService.onModuleInit — this HTTP
// server exists only for a health check. See .claude/rules/architecture.md.

import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { AppModule } from './app/app.module.js';

async function bootstrap() {
  const app = await NestFactory.create(AppModule);
  // SIGTERM/SIGINT -> WriterService.onModuleDestroy: revoke-time snapshot, then
  // LeaveGroup, so a restarted writer is assigned at once instead of waiting out
  // the dead member's session timeout. useProcessExit exits 0 instead of
  // re-raising the signal.
  app.enableShutdownHooks(['SIGTERM', 'SIGINT'], { useProcessExit: true });
  const port = process.env['PORT'] ?? 3004;
  await app.listen(port);
  Logger.log(`seat-writer health endpoint on http://localhost:${port}/health`);
}

bootstrap();
