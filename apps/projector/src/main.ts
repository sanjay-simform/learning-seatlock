import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { MicroserviceOptions, Transport } from '@nestjs/microservices';
import { EVENTS_TOPIC, consumerGroup } from '@seatlock/messaging';
import { AppModule } from './app/app.module.js';

async function bootstrap() {
  const brokers = [process.env['KAFKA_BROKERS'] ?? 'localhost:19092'];

  const app = await NestFactory.create(AppModule);
  app.connectMicroservice<MicroserviceOptions>({
    transport: Transport.KAFKA,
    options: {
      client: { brokers },
      consumer: { groupId: consumerGroup('projector', 'seatmap') },
      subscribe: { fromBeginning: true },
      // Nest's default parser calls .toString() on every message value unless
      // told to keep binary -- silently mangling our protobuf-encoded envelope
      // bytes. Found by actually running this: a real DataView/ArrayBuffer
      // error at decode time, not a typecheck.
      parser: { keepBinary: true },
    },
  });

  await app.startAllMicroservices();
  Logger.log(`projector consuming ${EVENTS_TOPIC} from ${brokers.join(',')}`);

  const port = process.env['PORT'] ?? 3002;
  await app.listen(port);
  Logger.log(`projector health endpoint on http://localhost:${port}/health`);
}

bootstrap();
