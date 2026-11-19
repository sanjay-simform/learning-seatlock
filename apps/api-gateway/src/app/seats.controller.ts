import { BadRequestException, Body, Controller, Get, Headers, HttpCode, Param, Post } from '@nestjs/common';
import { ApiHeader, ApiOperation, ApiParam, ApiResponse, ApiTags } from '@nestjs/swagger';
import { newId, runWithCorrelation } from '@seatlock/logging';
import { CommandProducerService } from './command-producer.service.js';
import { mintHold } from './hold-id.js';
import { HoldSeatsDto } from './hold-seats.dto.js';
import { ParseSafeIdPipe } from './safe-id.pipe.js';
import { SeatmapQueryService } from './seatmap-query.service.js';

// Upper bound: one day keeps the expiry timer well inside the delayed-message
// exchange's x-delay range and the proto's int32 ttlSeconds.
const MAX_HOLD_TTL_SECONDS = 86_400;

function readHoldTtlSeconds(): number {
  const raw = process.env['HOLD_TTL_SECONDS'] ?? '300';
  const ttl = Number(raw);
  if (!Number.isInteger(ttl) || ttl <= 0 || ttl > MAX_HOLD_TTL_SECONDS) {
    throw new Error(`HOLD_TTL_SECONDS must be an integer in 1..${MAX_HOLD_TTL_SECONDS}, got "${raw}"`);
  }
  return ttl;
}

const HOLD_TTL_SECONDS = readHoldTtlSeconds();

@ApiTags('performances')
@Controller('performances')
export class SeatsController {
  constructor(
    private readonly commands: CommandProducerService,
    private readonly seatmap: SeatmapQueryService,
  ) {}

  @Get(':id/seatmap')
  @ApiOperation({ summary: 'Current seat map for a performance (read model, may lag the log slightly)' })
  @ApiParam({ name: 'id' })
  async getSeatMap(@Param('id', new ParseSafeIdPipe()) performanceId: string) {
    return { performanceId, seats: await this.seatmap.getSeatMap(performanceId) };
  }

  @Post(':id/holds')
  @HttpCode(202)
  @ApiOperation({
    summary: 'Ask to hold seats. Async: the outcome (SeatsHeld/SeatsHeldRejected) arrives over ' +
      'the realtime-gateway WebSocket, not in this response -- see .claude/rules/architecture.md.',
  })
  @ApiParam({ name: 'id' })
  @ApiHeader({ name: 'Idempotency-Key', required: false, description: 'Retry key (<=200 chars): same key -> same holdId, duplicate dropped' })
  @ApiResponse({ status: 202, description: 'Command accepted for processing; outcome via WebSocket' })
  async holdSeats(
    @Param('id', new ParseSafeIdPipe()) performanceId: string,
    @Body() body: HoldSeatsDto,
    @Headers('idempotency-key') idempotencyHeader?: string,
  ) {
    if (idempotencyHeader !== undefined && (idempotencyHeader.length === 0 || idempotencyHeader.length > 200)) {
      throw new BadRequestException('Idempotency-Key must be 1..200 chars');
    }
    const { holdId, idempotencyKey } = mintHold(performanceId, idempotencyHeader);
    const correlationId = newId();

    await runWithCorrelation({ correlationId, causationId: correlationId }, async () => {
      await this.commands.send(
        {
          type: 'HoldSeats',
          performanceId,
          seatIds: body.seatIds,
          holdId,
          idempotencyKey,
          requestedAtMs: Date.now(),
          ttlSeconds: HOLD_TTL_SECONDS,
        },
        { correlationId, causationId: correlationId },
      );
    });

    return { accepted: true, correlationId, holdId };
  }
}
