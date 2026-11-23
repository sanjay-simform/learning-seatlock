// api-gateway's only write path: encode a domain Command and produce it to
// seatlock.commands.v1. Uses Nest's Kafka ClientKafka (kafkajs-based) rather
// than the raw confluent client -- api-gateway is a producer only, with no
// rebalance/manual-offset needs, so it doesn't need seat-writer's direct
// client access. See .claude/rules/decisions.md #24.

import { Inject, Injectable, OnModuleInit } from '@nestjs/common';
import { ClientKafka } from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';
import { COMMANDS_TOPIC, SAGA_COMMANDS_TOPIC, WAITING_ROOM_COMMANDS_TOPIC, SCANS_TOPIC, DEV_PARTITION_COUNT, partitionForKey, type EnvelopeMeta, type PackMeta } from '@seatlock/messaging';
import { encodeCommand, keyForCommand } from '@seatlock/seat-map-codec';
import { encodeSagaCommand, keyForSagaCommand, type SagaCommand } from '@seatlock/checkout-codec';
import { encodeWaitingRoomCommand, keyForWaitingRoomCommand } from '@seatlock/waiting-room-codec';
import { encodeTicketScanned, keyForTicketScanned } from '@seatlock/gate-codec';
import type { Command, TicketScannedFact, WaitingRoomInput } from '@seatlock/domain';

export const COMMAND_KAFKA_CLIENT = 'COMMAND_KAFKA_CLIENT';

@Injectable()
export class CommandProducerService implements OnModuleInit {
  // Test-only override: e2e specs produce scans to a run-scoped topic. Production always uses seatlock.scans.v1.
  private readonly scansTopic = process.env['API_GATEWAY_SCANS_TOPIC'] ?? SCANS_TOPIC;

  constructor(@Inject(COMMAND_KAFKA_CLIENT) private readonly client: ClientKafka) {}

  async onModuleInit(): Promise<void> {
    await this.client.connect();
  }

  async send(command: Command, meta: EnvelopeMeta): Promise<void> {
    const packed = encodeCommand(command, meta);
    const key = keyForCommand(command);
    // Explicit partition, not kafkajs's built-in partitioner -- see
    // KafkaProducer.send's doc comment and messaging.md's gotchas section.
    // Nest's serializer passes unrecognized fields like `partition` straight
    // through to kafkajs's producer.send(), which honors a per-message
    // partition and skips its own partitioner entirely.
    const partition = partitionForKey(key, DEV_PARTITION_COUNT);
    await firstValueFrom(
      this.client.emit(COMMANDS_TOPIC, {
        key,
        value: Buffer.from(packed.bytes),
        headers: packed.headers,
        partition,
      }),
    );
  }

  /** Saga input (StartCheckout) to seatlock.saga-commands.v1, same explicit-partition rule as send(). */
  async sendSagaCommand(input: SagaCommand, meta: EnvelopeMeta): Promise<void> {
    const packed = encodeSagaCommand(input, meta);
    const key = keyForSagaCommand(input);
    await firstValueFrom(
      this.client.emit(SAGA_COMMANDS_TOPIC, {
        key,
        value: Buffer.from(packed.bytes),
        headers: packed.headers,
        partition: partitionForKey(key, DEV_PARTITION_COUNT),
      }),
    );
  }

  /** Waiting-room input (JoinQueue/LeaveQueue) to seatlock.waiting-room-commands.v1, same explicit-partition rule. */
  async sendWaitingRoomCommand(input: WaitingRoomInput, meta: EnvelopeMeta): Promise<void> {
    const packed = encodeWaitingRoomCommand(input, meta);
    const key = keyForWaitingRoomCommand(input);
    await firstValueFrom(
      this.client.emit(WAITING_ROOM_COMMANDS_TOPIC, {
        key,
        value: Buffer.from(packed.bytes),
        headers: packed.headers,
        partition: partitionForKey(key, DEV_PARTITION_COUNT),
      }),
    );
  }

  /** Device scan fact (TicketScanned) to seatlock.scans.v1, same explicit-partition rule. */
  async sendScan(fact: TicketScannedFact, meta: PackMeta): Promise<void> {
    const packed = encodeTicketScanned(fact, meta);
    const key = keyForTicketScanned(fact);
    await firstValueFrom(
      this.client.emit(this.scansTopic, {
        key,
        value: Buffer.from(packed.bytes),
        headers: packed.headers,
        partition: partitionForKey(key, DEV_PARTITION_COUNT),
      }),
    );
  }
}
