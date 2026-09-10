// api-gateway's only write path: encode a domain Command and produce it to
// seatlock.commands.v1. Uses Nest's Kafka ClientKafka (kafkajs-based) rather
// than the raw confluent client -- api-gateway is a producer only, with no
// rebalance/manual-offset needs, so it doesn't need seat-writer's direct
// client access. See .claude/rules/decisions.md #24.

import { Inject, Injectable, OnModuleInit } from '@nestjs/common';
import { ClientKafka } from '@nestjs/microservices';
import { firstValueFrom } from 'rxjs';
import { COMMANDS_TOPIC, type EnvelopeMeta } from '@seatlock/messaging';
import { encodeCommand, keyForCommand } from '@seatlock/seat-map-codec';
import type { Command } from '@seatlock/domain';

export const COMMAND_KAFKA_CLIENT = 'COMMAND_KAFKA_CLIENT';

@Injectable()
export class CommandProducerService implements OnModuleInit {
  constructor(@Inject(COMMAND_KAFKA_CLIENT) private readonly client: ClientKafka) {}

  async onModuleInit(): Promise<void> {
    await this.client.connect();
  }

  async send(command: Command, meta: EnvelopeMeta): Promise<void> {
    const packed = encodeCommand(command, meta);
    await firstValueFrom(
      this.client.emit(COMMANDS_TOPIC, {
        key: keyForCommand(command),
        value: Buffer.from(packed.bytes),
        headers: packed.headers,
      }),
    );
  }
}
