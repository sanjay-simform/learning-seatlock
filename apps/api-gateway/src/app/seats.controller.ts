import { Body, Controller, Get, HttpCode, Param, Post } from '@nestjs/common';
import { ApiOperation, ApiParam, ApiResponse, ApiTags } from '@nestjs/swagger';
import { newId, runWithCorrelation } from '@seatlock/logging';
import { CommandProducerService } from './command-producer.service.js';
import { HoldSeatsDto } from './hold-seats.dto.js';
import { SeatmapQueryService } from './seatmap-query.service.js';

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
  async getSeatMap(@Param('id') performanceId: string) {
    return { performanceId, seats: await this.seatmap.getSeatMap(performanceId) };
  }

  @Post(':id/holds')
  @HttpCode(202)
  @ApiOperation({
    summary: 'Ask to hold seats. Async: the outcome (SeatsHeld/SeatsHeldRejected) arrives over ' +
      'the realtime-gateway WebSocket, not in this response -- see .claude/rules/architecture.md.',
  })
  @ApiParam({ name: 'id' })
  @ApiResponse({ status: 202, description: 'Command accepted for processing; outcome via WebSocket' })
  async holdSeats(@Param('id') performanceId: string, @Body() body: HoldSeatsDto) {
    const correlationId = newId();

    await runWithCorrelation({ correlationId, causationId: correlationId }, async () => {
      await this.commands.send(
        {
          type: 'HoldSeats',
          performanceId,
          seatIds: body.seatIds,
          holdId: body.holdId,
          requestedAtMs: Date.now(),
        },
        { correlationId, causationId: correlationId },
      );
    });

    return { accepted: true, correlationId, holdId: body.holdId };
  }
}
