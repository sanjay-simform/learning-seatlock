import { Module } from '@nestjs/common';
import { Client, credentials } from '@grpc/grpc-js';
import { ClientsModule, Transport } from '@nestjs/microservices';
import { ADMISSION_GATE, readAdmissionGate } from './admission-token.js';
import { GATES_CONFIG, readGatesConfig } from './gate-key.js';
import { GATE_REDIS, GateQueryService } from './gate-query.service.js';
import { GatesController } from './gates.controller.js';
import { TicketController } from './ticket.controller.js';
import { createRedisClient } from '@seatlock/messaging';
import { COMMAND_KAFKA_CLIENT, CommandProducerService } from './command-producer.service.js';
import { OrderQueryService } from './order-query.service.js';
import { OrdersController } from './orders.controller.js';
import { QueueController } from './queue.controller.js';
import { QueueQueryService } from './queue-query.service.js';
import { SeatmapQueryService } from './seatmap-query.service.js';
import { SeatsController } from './seats.controller.js';
import { TelemetryController } from './telemetry.controller.js';
import { readTelemetryGrpcUrl, TELEMETRY_CLIENT, TelemetryQueryService } from './telemetry-query.service.js';

// Gate routes exist only when GATES_ENABLED=true (disabled: controllers unregistered -> 404, no Redis client opened).
const gatesConfig = readGatesConfig(process.env);

@Module({
  imports: [
    ClientsModule.register([
      {
        name: COMMAND_KAFKA_CLIENT,
        transport: Transport.KAFKA,
        options: {
          client: { clientId: 'api-gateway', brokers: [process.env['KAFKA_BROKERS'] ?? 'localhost:19092'] },
          // No partitioner config here: CommandProducerService computes an
          // explicit partition itself (partitionForKey) and passes it per
          // message, bypassing kafkajs's built-in partitioner entirely -- see
          // that service and messaging.md's gotchas section for why trusting
          // a partitioner to agree with librdkafka's was a real, verified bug.
          producer: { allowAutoTopicCreation: false },
        },
      },
    ]),
  ],
  controllers: [SeatsController, OrdersController, QueueController, TelemetryController, ...(gatesConfig.enabled ? [GatesController, TicketController] : [])],
  providers: [CommandProducerService, SeatmapQueryService, OrderQueryService, QueueQueryService, { provide: ADMISSION_GATE, useValue: readAdmissionGate(process.env) },
    // Lazy channel: constructing the client does not connect, so the gateway boots with telemetry down.
    { provide: TELEMETRY_CLIENT, useFactory: () => new Client(readTelemetryGrpcUrl(process.env), credentials.createInsecure()) },
    TelemetryQueryService,
    { provide: GATES_CONFIG, useValue: gatesConfig },
    ...(gatesConfig.enabled ? [{ provide: GATE_REDIS, useFactory: () => createRedisClient() }, GateQueryService] : []),
  ],
})
export class AppModule {}
