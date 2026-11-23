import { Logger, ValidationPipe } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { DocumentBuilder, SwaggerModule } from '@nestjs/swagger';
import { ensureTopics } from '@seatlock/messaging';
import { AppModule } from './app/app.module.js';

async function bootstrap() {
  // Same as realtime-gateway: idempotent create-only, so seatlock.scans.v1 exists before the first sync (fatal if the broker is down).
  await ensureTopics({ brokers: process.env['KAFKA_BROKERS'] ?? 'localhost:19092' });
  const app = await NestFactory.create(AppModule);
  app.enableCors({ origin: '*' });
  app.setGlobalPrefix('api');
  app.useGlobalPipes(new ValidationPipe({ whitelist: true, transform: true }));

  const config = new DocumentBuilder()
    .setTitle('seatlock api-gateway')
    .setDescription('REST boundary — see .claude/rules/architecture.md for what this can and cannot do')
    .setVersion('1.0')
    .build();
  SwaggerModule.setup('api/docs', app, SwaggerModule.createDocument(app, config));

  const port = process.env['PORT'] ?? 3000;
  await app.listen(port);
  Logger.log(`api-gateway on http://localhost:${port}/api (docs: /api/docs)`);
}

bootstrap();
