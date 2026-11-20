import { BadRequestException, Body, Controller, Get, Headers, HttpCode, Inject, Param, Post, UnauthorizedException } from '@nestjs/common';
import { ApiHeader, ApiOperation, ApiParam, ApiResponse, ApiTags } from '@nestjs/swagger';
import { newId, runWithCorrelation } from '@seatlock/logging';
import { ADMISSION_GATE, verifyAdmissionToken, type AdmissionGate } from './admission-token.js';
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
    @Inject(ADMISSION_GATE) private readonly gate: AdmissionGate,
  ) {}

  @Get()
  @ApiOperation({ summary: 'List performances (from seat-map read models) with seat status counts' })
  async list() {
    return { performances: await this.seatmap.listPerformances() };
  }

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
  @ApiHeader({ name: 'X-Admission-Token', required: false, description: 'Required when the waiting room is enabled' })
  @ApiResponse({ status: 202, description: 'Command accepted for processing; outcome via WebSocket' })
  @ApiResponse({ status: 401, description: 'Waiting room enabled and admission token missing/invalid/expired' })
  async holdSeats(
    @Param('id', new ParseSafeIdPipe()) performanceId: string,
    @Body() body: HoldSeatsDto,
    @Headers('idempotency-key') idempotencyHeader?: string,
    @Headers('x-admission-token') admissionToken?: string,
  ) {
    if (this.gate.enabled && !verifyAdmissionToken(this.gate.secret, performanceId, admissionToken ?? '', Date.now())) {
      throw new UnauthorizedException('valid X-Admission-Token required');
    }
    if (idempotencyHeader !== undefined && (idempotencyHeader.length === 0 || idempotencyHeader.length > 200)) {
      throw new BadRequestException('Idempotency-Key must be 1..200 chars');
    }
    const { holdId } = mintHold(performanceId, idempotencyHeader);
    const correlationId = newId();

    await runWithCorrelation({ correlationId, causationId: correlationId }, async () => {
      await this.commands.send(
        {
          type: 'HoldSeats',
          performanceId,
          seatIds: body.seatIds,
          holdId,
          requestedAtMs: Date.now(),
          ttlSeconds: HOLD_TTL_SECONDS,
        },
        { correlationId, causationId: correlationId },
      );
    });

    return { accepted: true, correlationId, holdId };
  }
}
