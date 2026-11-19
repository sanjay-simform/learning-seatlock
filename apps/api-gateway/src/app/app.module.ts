import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';
import { COMMAND_KAFKA_CLIENT, CommandProducerService } from './command-producer.service.js';
import { OrderQueryService } from './order-query.service.js';
import { OrdersController } from './orders.controller.js';
import { SeatmapQueryService } from './seatmap-query.service.js';
import { SeatsController } from './seats.controller.js';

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
  controllers: [SeatsController, OrdersController],
  providers: [CommandProducerService, SeatmapQueryService, OrderQueryService],
})
export class AppModule {}
