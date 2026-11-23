import { ConflictException, Controller, Get, Inject, NotFoundException, Param } from '@nestjs/common';
import { ApiOperation, ApiParam, ApiResponse, ApiTags } from '@nestjs/swagger';
import { signTicket } from '@seatlock/ticket-credential';
import { GATES_CONFIG, type GatesConfig } from './gate-key.js';
import { GateQueryService } from './gate-query.service.js';
import { ParseSafeIdPipe } from './safe-id.pipe.js';

@ApiTags('tickets')
@Controller()
export class TicketController {
  constructor(
    private readonly gates: GateQueryService,
    @Inject(GATES_CONFIG) private readonly config: GatesConfig,
  ) {}

  // Not gate-key protected: the buyer's route, capability-gated by the unguessable orderId (like GET /orders/:orderId).
  @Get('orders/:orderId/tickets')
  @ApiOperation({ summary: 'Signed ticket credentials of a CONFIRMED, non-revoked order' })
  @ApiParam({ name: 'orderId' })
  @ApiResponse({ status: 404, description: 'Unknown order' })
  @ApiResponse({ status: 409, description: 'Order not CONFIRMED, or refunded/revoked' })
  async tickets(@Param('orderId', new ParseSafeIdPipe()) orderId: string) {
    const cfg = this.config;
    if (!cfg.enabled) throw new NotFoundException();
    const order = await this.gates.getOrderForTickets(orderId);
    if (!order) throw new NotFoundException('order not found');
    if (order.status !== 'CONFIRMED' || order.revoked || order.performanceId === '') throw new ConflictException('order has no valid tickets');
    return {
      tickets: order.seatIds.map((seatId) => {
        const ticketId = `${orderId}:${seatId}`;
        return { ticketId, seatId, credential: signTicket(cfg.signingKeyPem, order.performanceId, ticketId) };
      }),
    };
  }
}
