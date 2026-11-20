import { Controller, Get, NotFoundException, Param } from '@nestjs/common';
import { ApiOperation, ApiParam, ApiResponse, ApiTags } from '@nestjs/swagger';
import { ParseSafeIdPipe } from './safe-id.pipe.js';
import { TelemetryQueryService } from './telemetry-query.service.js';

@ApiTags('telemetry')
@Controller('sessions/:sessionId')
export class TelemetryController {
  constructor(private readonly telemetry: TelemetryQueryService) {}

  // Unauthenticated by design until admin auth lands (same as POST /performances/:id/cancel).
  @Get('bot-score')
  @ApiOperation({ summary: 'Bot score for a session (gRPC read-through to telemetry)' })
  @ApiParam({ name: 'sessionId' })
  @ApiResponse({ status: 404, description: 'No score for this session' })
  @ApiResponse({ status: 503, description: 'Telemetry unavailable' })
  async botScore(@Param('sessionId', new ParseSafeIdPipe()) sessionId: string) {
    const r = await this.telemetry.getBotScore(sessionId);
    if (!r.found) throw new NotFoundException('no bot score for session');
    return { sessionId, score: r.score, reasons: r.reasons, windowStartMs: Number(r.windowStartMs) };
  }
}
