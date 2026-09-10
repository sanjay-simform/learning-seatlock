// Consumes seatlock.events.v1 and maintains two derived read models (Postgres +
// Redis) -- see .claude/rules/architecture.md invariant 1: both must be fully
// rebuildable from this stream alone. Every write here is idempotent (upsert /
// natural-key update), never a bare insert -- see event-sourcing.md#idempotency.

import { Controller, Logger, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { EventPattern, Payload } from '@nestjs/microservices';
import { EVENTS_TOPIC, createRedisClient, seatMapRedisKey, unpackEnvelope, type Redis } from '@seatlock/messaging';
import { createDataSource, seatProjectionRepository, type DataSource } from '@seatlock/persistence';
import { decodeEvent, holdFields, seedFields } from '@seatlock/seat-map-codec';
import { createLogger, runWithCorrelation } from '@seatlock/logging';

@Controller()
export class ProjectionController implements OnModuleInit, OnModuleDestroy {
  private readonly nestLog = new Logger(ProjectionController.name);
  private readonly log = createLogger({ service: 'projector' });
  private readonly redis: Redis = createRedisClient();
  private dataSource!: DataSource;
  private repo!: ReturnType<typeof seatProjectionRepository>;

  async onModuleInit(): Promise<void> {
    this.dataSource = createDataSource();
    await this.dataSource.initialize();
    this.repo = seatProjectionRepository(this.dataSource);
    this.nestLog.log('projector ready');
  }

  async onModuleDestroy(): Promise<void> {
    await this.dataSource?.destroy();
    this.redis.disconnect();
  }

  @EventPattern(EVENTS_TOPIC)
  async handleEvent(@Payload() data: Buffer): Promise<void> {
    const envelope = unpackEnvelope(data);
    const event = decodeEvent(envelope);
    if (!event) {
      this.log.warn({ type: envelope.type }, 'unrecognized event type, skipping');
      return;
    }

    await runWithCorrelation(
      { correlationId: envelope.correlationId, causationId: envelope.eventId },
      async () => {
        switch (event.type) {
          case 'PerformanceSeeded': {
            await this.repo.upsertMany(
              event.seats.map((seat) => ({
                performanceId: event.performanceId,
                seatId: seat.seatId,
                section: seat.section,
                priceTierId: seat.priceTierId,
                status: 'AVAILABLE' as const,
                holdId: null,
              })),
            );
            await this.redis.hset(seatMapRedisKey(event.performanceId), seedFields(event.seats));
            break;
          }
          case 'SeatsHeld': {
            const affected = await this.repo.markHeld(event.performanceId, event.seatIds, event.holdId);
            if (affected !== event.seatIds.length) {
              this.log.error(
                { performanceId: event.performanceId, seatIds: event.seatIds, affected },
                'markHeld affected fewer rows than expected -- projection is missing a seed row',
              );
            }
            await this.redis.hset(seatMapRedisKey(event.performanceId), holdFields(event.seatIds, event.holdId));
            break;
          }
          case 'PerformanceSeedRejected':
          case 'SeatsHeldRejected':
            break; // rejections carry no projection change
        }

        this.log.info({ eventType: event.type, performanceId: event.performanceId }, 'projected');
      },
    );
  }
}
