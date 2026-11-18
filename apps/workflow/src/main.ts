// workflow: stateless. Timers live in RabbitMQ; hold events come from Kafka. HTTP is health only.
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import {
  EVENTS_TOPIC,
  EventConsumer,
  KafkaProducer,
  WorkQueue,
  consumerGroup,
  topology,
} from '@seatlock/messaging';
import { AppModule } from './app/app.module.js';
import { createEventHandler } from './app/event-handler.js';
import { createExpireHandler } from './app/expire-consumer.js';
import { assertNotificationDriver, sendNotification } from './app/notify-consumer.js';

async function bootstrap() {
  assertNotificationDriver();
  const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
  // Prefix/group/topic overrides exist for integration tests only (same pattern as projector's PROJECTOR_EVENTS_TOPIC).
  const prefix = process.env['WORK_QUEUE_PREFIX'] ?? '';
  const { queues } = topology(prefix);

  const queue = new WorkQueue({ prefix });
  await queue.connect([queues.holdExpire, queues.notifyEmail]);

  const producer = new KafkaProducer({ 'bootstrap.servers': brokers });
  await producer.connect();

  await queue.consume(queues.holdExpire, createExpireHandler(producer));
  await queue.consume(queues.notifyEmail, sendNotification);

  const consumer = new EventConsumer({
    brokers,
    groupId: consumerGroup('workflow', process.env['WORKFLOW_GROUP_PURPOSE'] ?? 'holds'),
    topic: process.env['WORKFLOW_EVENTS_TOPIC'] ?? EVENTS_TOPIC,
    onMessage: createEventHandler(queue),
  });
  await consumer.start();

  const app = await NestFactory.create(AppModule);
  const shutdown = async () => {
    await consumer.stop();
    await queue.close();
    await producer.disconnect();
    process.exit(0);
  };
  process.on('SIGTERM', () => void shutdown());
  process.on('SIGINT', () => void shutdown());

  const port = process.env['PORT'] ?? 3003;
  await app.listen(port);
  Logger.log(`workflow health on http://localhost:${port}/health`);
}

bootstrap();
