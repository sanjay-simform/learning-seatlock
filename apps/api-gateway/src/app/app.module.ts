import { Module } from '@nestjs/common';
import { ClientsModule, Transport } from '@nestjs/microservices';
import { COMMAND_KAFKA_CLIENT, CommandProducerService } from './command-producer.service.js';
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
          producer: { allowAutoTopicCreation: false },
        },
      },
    ]),
  ],
  controllers: [SeatsController],
  providers: [CommandProducerService, SeatmapQueryService],
})
export class AppModule {}
