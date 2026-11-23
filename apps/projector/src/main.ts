// Five independent Kafka consumer groups (seatmap-postgres/-redis, orders-redis, waiting-room-redis, gate-redis), one per read model, so either can be
// dropped and rebuilt without touching the other -- see
// docs/specs/phase-3-independent-projections.md. Deliberately NOT Nest's Kafka
// transport: connectMicroservice() binds every @EventPattern handler in the
// module to every microservice connection (verified against
// @nestjs/microservices' nest-microservice.js), which would cross-bind both
// handlers to both groups. HTTP health stays on plain NestFactory.create().

import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import { EVENTS_TOPIC, EventConsumer, SAGA_TOPIC, SCANS_TOPIC, WAITING_ROOM_TOPIC, consumerGroup, createRedisClient, ensureTopics } from '@seatlock/messaging';
import { createDataSource, seatProjectionRepository } from '@seatlock/persistence';
import { AppModule } from './app/app.module.js';
import { createPostgresProjectionHandler } from './app/postgres-projection.js';
import { createOrdersProjectionHandler } from './app/orders-projection.js';
import { createGateProjectionHandler } from './app/gate-projection.js';
import { createWaitingRoomProjectionHandler } from './app/waiting-room-projection.js';
import { createRedisProjectionHandler } from './app/redis-projection.js';

async function bootstrap() {
  const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';

  // The saga topic is normally created by workflow; ensure it so a projector started first does
  // not subscribe to a missing topic. Create-only and idempotent.
  await ensureTopics({ brokers });

  const dataSource = createDataSource();
  await dataSource.initialize();
  const repo = seatProjectionRepository(dataSource);
  const redis = createRedisClient();

  // Overridable for integration tests that need a fully private, throwaway
  // topic on a shared broker (same pattern as KAFKA_BROKERS above) --
  // production always consumes the real events topic.
  const topic = process.env['PROJECTOR_EVENTS_TOPIC'] ?? EVENTS_TOPIC;

  const postgresConsumer = new EventConsumer({
    brokers,
    groupId: consumerGroup('projector', 'seatmap-postgres'),
    topic,
    onMessage: createPostgresProjectionHandler(repo),
  });
  const redisConsumer = new EventConsumer({
    brokers,
    groupId: consumerGroup('projector', 'seatmap-redis'),
    topic,
    onMessage: createRedisProjectionHandler(redis),
  });
  const sagaTopic = process.env['PROJECTOR_SAGA_TOPIC'] ?? SAGA_TOPIC;
  const ordersConsumer = new EventConsumer({
    brokers,
    groupId: consumerGroup('projector', 'orders-redis'),
    topic: sagaTopic,
    onMessage: createOrdersProjectionHandler(redis),
  });
  const waitingRoomTopic = process.env['PROJECTOR_WAITING_ROOM_TOPIC'] ?? WAITING_ROOM_TOPIC;
  const waitingRoomConsumer = new EventConsumer({
    brokers,
    // Test-only override: a rebuild test deletes this group, so it must never be the shared one.
    groupId: consumerGroup('projector', process.env['PROJECTOR_WAITING_ROOM_GROUP_PURPOSE'] ?? 'waiting-room-redis'),
    topic: waitingRoomTopic,
    onMessage: createWaitingRoomProjectionHandler(redis),
  });
  const scansTopic = process.env['PROJECTOR_SCANS_TOPIC'] ?? SCANS_TOPIC;
  const gateConsumer = new EventConsumer({
    brokers,
    groupId: consumerGroup('projector', process.env['PROJECTOR_GATE_GROUP_PURPOSE'] ?? 'gate-redis'),
    topic: scansTopic,
    onMessage: createGateProjectionHandler(redis),
  });
  await Promise.all([postgresConsumer.start(), redisConsumer.start(), ordersConsumer.start(), waitingRoomConsumer.start(), gateConsumer.start()]);
  Logger.log(`projector consuming ${topic} + ${sagaTopic} + ${waitingRoomTopic} + ${scansTopic} from ${brokers} on five independent groups`);

  const app = await NestFactory.create(AppModule);

  const shutdown = async () => {
    await Promise.all([postgresConsumer.stop(), redisConsumer.stop(), ordersConsumer.stop(), waitingRoomConsumer.stop(), gateConsumer.stop(), dataSource.destroy()]);
    redis.disconnect();
    process.exit(0);
  };
  process.on('SIGTERM', () => void shutdown());
  process.on('SIGINT', () => void shutdown());

  const port = process.env['PORT'] ?? 3002;
  await app.listen(port);
  Logger.log(`projector health endpoint on http://localhost:${port}/health`);
}

bootstrap();
