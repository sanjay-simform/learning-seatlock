// workflow: hold-lifecycle timers + notifications (stateless, group seatlock.workflow.holds) and the
// checkout saga (stateful single writer, group seatlock.workflow.saga, state rebuilt from saga.v1) and the
// waiting room (stateful single writer, group seatlock.workflow.waiting-room, state rebuilt from waiting-room.v1).
// Timers and PSP tasks live in RabbitMQ. HTTP is health + PSP inspection only.
import { Logger } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import {
  EVENTS_TOPIC,
  EventConsumer,
  KafkaProducer,
  PartitionedCommandConsumer,
  SAGA_COMMANDS_TOPIC,
  SAGA_TOPIC,
  WAITING_ROOM_COMMANDS_TOPIC,
  WAITING_ROOM_TOPIC,
  WorkQueue,
  consumerGroup,
  ensureTopics,
  topology,
} from '@seatlock/messaging';
import { AppModule } from './app/app.module.js';
import { createEventHandler } from './app/event-handler.js';
import { createExpireHandler } from './app/expire-consumer.js';
import { assertNotificationDriver, sendNotification } from './app/notify-consumer.js';
import { pspSingleton } from './app/psp/psp.js';
import { startPspConsumers } from './app/psp/psp-consumers.js';
import { createSagaPorts, createSendSagaCommand } from './app/saga/ports.js';
import { SagaHost } from './app/saga/saga-host.js';
import { createTimeoutHandler, readPaymentTimeoutMs } from './app/saga/timeout-consumer.js';
import { createWaitingRoomPorts } from './app/waiting-room/ports.js';
import { readWaitingRoomOptions, WaitingRoomHost } from './app/waiting-room/waiting-room-host.js';

async function bootstrap() {
  assertNotificationDriver();
  const paymentTimeoutMs = readPaymentTimeoutMs();
  const waitingRoomOptions = readWaitingRoomOptions();
  const brokers = process.env['KAFKA_BROKERS'] ?? 'localhost:19092';
  // Prefix/group/topic overrides exist for integration tests only (same pattern as projector's PROJECTOR_EVENTS_TOPIC).
  const prefix = process.env['WORK_QUEUE_PREFIX'] ?? '';
  const eventsTopic = process.env['WORKFLOW_EVENTS_TOPIC'] ?? EVENTS_TOPIC;
  const sagaTopic = process.env['WORKFLOW_SAGA_TOPIC'] ?? SAGA_TOPIC;
  const sagaCommandsTopic = process.env['WORKFLOW_SAGA_COMMANDS_TOPIC'] ?? SAGA_COMMANDS_TOPIC;
  const waitingRoomTopic = process.env['WORKFLOW_WAITING_ROOM_TOPIC'] ?? WAITING_ROOM_TOPIC;
  const waitingRoomCommandsTopic = process.env['WORKFLOW_WAITING_ROOM_COMMANDS_TOPIC'] ?? WAITING_ROOM_COMMANDS_TOPIC;
  const { queues } = topology(prefix);

  // Create-only and idempotent: the saga and waiting-room consumers/producers need saga.v1 / saga-commands.v1 /
  // waiting-room(.commands).v1 to exist
  // (test-only overridden topics are created by the test).
  await ensureTopics({ brokers });

  const queue = new WorkQueue({ prefix });
  await queue.connect([queues.holdExpire, queues.notifyEmail, queues.paymentCharge, queues.paymentRefund, queues.paymentTimeout]);

  const producer = new KafkaProducer({ 'bootstrap.servers': brokers });
  await producer.connect();
  const sendSagaCommand = createSendSagaCommand(producer, sagaCommandsTopic);

  await queue.consume(queues.holdExpire, createExpireHandler(producer));
  await queue.consume(queues.notifyEmail, sendNotification);
  await queue.consume(queues.paymentTimeout, createTimeoutHandler(sendSagaCommand));
  const psp = await startPspConsumers({ queue, psp: pspSingleton, sendSagaCommand, queues });

  const consumer = new EventConsumer({
    brokers,
    groupId: consumerGroup('workflow', process.env['WORKFLOW_GROUP_PURPOSE'] ?? 'holds'),
    topic: eventsTopic,
    onMessage: createEventHandler(queue),
  });
  await consumer.start();

  const host = new SagaHost(createSagaPorts({ brokers, sagaTopic, producer, queue, queues }), {
    eventsTopic,
    sagaCommandsTopic,
    paymentTimeoutMs,
  });
  const sagaConsumer = new PartitionedCommandConsumer({
    brokers,
    groupId: consumerGroup('workflow', process.env['WORKFLOW_SAGA_GROUP_PURPOSE'] ?? 'saga'),
    topics: [eventsTopic, sagaCommandsTopic],
    restorePartition: (partition) => host.restorePartition(partition),
    onMessage: (message) => host.handleMessage(message),
    onPartitionsRevoked: (partitions) => host.onPartitionsRevoked(partitions),
  });
  await sagaConsumer.start();

  const waitingRoom = new WaitingRoomHost(
    createWaitingRoomPorts({ brokers, topic: waitingRoomTopic, commandsTopic: waitingRoomCommandsTopic, producer }),
    waitingRoomOptions,
  );
  const waitingRoomConsumer = new PartitionedCommandConsumer({
    brokers,
    groupId: consumerGroup('workflow', process.env['WORKFLOW_WAITING_ROOM_GROUP_PURPOSE'] ?? 'waiting-room'),
    topics: [waitingRoomCommandsTopic],
    restorePartition: (partition) => waitingRoom.restorePartition(partition),
    onMessage: (message) => waitingRoom.handleMessage(message),
    onPartitionsRevoked: (partitions) => waitingRoom.onPartitionsRevoked(partitions),
  });
  await waitingRoomConsumer.start();
  waitingRoom.startTicking();

  const app = await NestFactory.create(AppModule.register(host, waitingRoom));
  const shutdown = async () => {
    waitingRoom.stopTicking();
    await waitingRoomConsumer.stop();
    await sagaConsumer.stop(); // revoke runs; in-flight saga input finishes first
    await consumer.stop();
    psp.stop();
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
