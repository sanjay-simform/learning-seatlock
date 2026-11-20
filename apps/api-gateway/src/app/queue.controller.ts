import { Controller, Inject, Delete, Get, HttpCode, NotFoundException, Param, Post } from '@nestjs/common';
import { ApiOperation, ApiParam, ApiResponse, ApiTags } from '@nestjs/swagger';
import { newId, runWithCorrelation } from '@seatlock/logging';
import { ADMISSION_GATE, signAdmissionToken, type AdmissionGate } from './admission-token.js';
import { CommandProducerService } from './command-producer.service.js';
import { QueueQueryService } from './queue-query.service.js';
import { ParseSafeIdPipe } from './safe-id.pipe.js';

@ApiTags('queue')
@Controller('performances/:id/queue')
export class QueueController {
  constructor(
    private readonly commands: CommandProducerService,
    private readonly queue: QueueQueryService,
    @Inject(ADMISSION_GATE) private readonly gate: AdmissionGate,
  ) {}

  @Post()
  @HttpCode(202)
  @ApiOperation({ summary: 'Join the waiting room. Async: poll GET .../queue/:ticketId.' })
  @ApiParam({ name: 'id' })
  @ApiResponse({ status: 202, description: 'JoinQueue accepted' })
  async join(@Param('id', new ParseSafeIdPipe()) performanceId: string) {
    const correlationId = newId();
    const ticketId = newId();
    await runWithCorrelation({ correlationId, causationId: correlationId }, async () => {
      await this.commands.sendWaitingRoomCommand(
        { type: 'JoinQueue', performanceId, ticketId, nowMs: Date.now() },
        { correlationId, causationId: correlationId },
      );
    });
    return { ticketId, correlationId };
  }

  @Get(':ticketId')
  @ApiOperation({ summary: 'Ticket status; position while WAITING, admissionToken while ADMITTED' })
  @ApiParam({ name: 'id' })
  @ApiParam({ name: 'ticketId' })
  @ApiResponse({ status: 404, description: 'Unknown ticket' })
  async status(
    @Param('id', new ParseSafeIdPipe()) performanceId: string,
    @Param('ticketId', new ParseSafeIdPipe()) ticketId: string,
  ) {
    const t = await this.queue.getTicket(performanceId, ticketId);
    if (!t) throw new NotFoundException('ticket not found');
    const admitted = t.status === 'ADMITTED' && t.admittedUntilMs !== undefined && t.admittedUntilMs > Date.now();
    return {
      ticketId,
      status: t.status,
      ...(t.status === 'WAITING' && t.position !== undefined ? { position: t.position } : {}),
      ...(t.admittedUntilMs !== undefined ? { admittedUntilMs: t.admittedUntilMs } : {}),
      ...(admitted && this.gate.enabled
        ? { admissionToken: signAdmissionToken(this.gate.secret, performanceId, ticketId, t.admittedUntilMs as number) }
        : {}),
    };
  }

  @Delete(':ticketId')
  @HttpCode(202)
  @ApiOperation({ summary: 'Leave the waiting room' })
  @ApiParam({ name: 'id' })
  @ApiParam({ name: 'ticketId' })
  async leave(
    @Param('id', new ParseSafeIdPipe()) performanceId: string,
    @Param('ticketId', new ParseSafeIdPipe()) ticketId: string,
  ) {
    const correlationId = newId();
    await runWithCorrelation({ correlationId, causationId: correlationId }, async () => {
      await this.commands.sendWaitingRoomCommand(
        { type: 'LeaveQueue', performanceId, ticketId },
        { correlationId, causationId: correlationId },
      );
    });
    return { accepted: true, correlationId };
  }
}
