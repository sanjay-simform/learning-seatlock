import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { EVENTS_TOPIC, consumerGroup } from '@seatlock/messaging';
import { AppModule } from './app/app.module.js';
import { RedisIoAdapter } from './app/redis-io.adapter.js';

async function bootstrap() {
  const brokers = [process.env['KAFKA_BROKERS'] ?? 'localhost:19092'];

  const app = await NestFactory.create(AppModule);
  app.useWebSocketAdapter(new RedisIoAdapter(app));
  app.connectMicroservice<MicroserviceOptions>({
    transport: Transport.KAFKA,
    options: {
      client: { brokers },
      consumer: { groupId: consumerGroup('realtime-gateway', 'seatmap') },
      subscribe: { fromBeginning: true },
      // See apps/projector/src/main.ts -- without this, Nest's parser
      // .toString()s our protobuf bytes before we ever see them.
      parser: { keepBinary: true },
    },
  });

  await app.startAllMicroservices();
  Logger.log(`realtime-gateway consuming ${EVENTS_TOPIC} from ${brokers.join(',')}`);

  const port = process.env['PORT'] ?? 3001;
  await app.listen(port);
  Logger.log(`realtime-gateway (Socket.io + HTTP health) on http://localhost:${port}`);
}

bootstrap();
