import { Body, Controller, Get, HttpCode, NotFoundException, Param, Post } from '@nestjs/common';
import { ApiOperation, ApiParam, ApiResponse, ApiTags } from '@nestjs/swagger';
import { newId, runWithCorrelation } from '@seatlock/logging';
import { CommandProducerService } from './command-producer.service.js';
import { CreateOrderDto } from './create-order.dto.js';
import { OrderQueryService } from './order-query.service.js';
import { ParseSafeIdPipe } from './safe-id.pipe.js';

@ApiTags('orders')
@Controller()
export class OrdersController {
  constructor(
    private readonly commands: CommandProducerService,
    private readonly orders: OrderQueryService,
  ) {}

  @Post('performances/:id/orders')
  @HttpCode(202)
  @ApiOperation({
    summary: 'Start checkout for a hold. Async: the hold is NOT checked here; the saga refunds/fails a bad hold. ' +
      'Poll GET /orders/:orderId.',
  })
  @ApiParam({ name: 'id' })
  @ApiResponse({ status: 202, description: 'StartCheckout accepted' })
  async createOrder(@Param('id', new ParseSafeIdPipe()) performanceId: string, @Body() body: CreateOrderDto) {
    const correlationId = newId();
    const orderId = newId();
    await runWithCorrelation({ correlationId, causationId: correlationId }, async () => {
      await this.commands.sendSagaCommand(
        {
          type: 'StartCheckout',
          orderId,
          performanceId,
          holdId: body.holdId,
          paymentToken: body.paymentToken,
          amountCents: body.amountCents,
        },
        { correlationId, causationId: correlationId },
      );
    });
    return { accepted: true, orderId, correlationId };
  }

  @Post('performances/:id/cancel')
  @HttpCode(202)
  // Unauthenticated by design for now: admin auth is a later phase.
  @ApiOperation({ summary: 'Cancel a performance (mass refund). Unauthenticated until admin auth lands.' })
  @ApiParam({ name: 'id' })
  @ApiResponse({ status: 202, description: 'CancelPerformance accepted' })
  async cancelPerformance(@Param('id', new ParseSafeIdPipe()) performanceId: string) {
    const correlationId = newId();
    await runWithCorrelation({ correlationId, causationId: correlationId }, async () => {
      await this.commands.send(
        { type: 'CancelPerformance', performanceId, requestedAtMs: Date.now() },
        { correlationId, causationId: correlationId },
      );
    });
    return { accepted: true, correlationId };
  }

  @Get('orders/:orderId')
  @ApiOperation({ summary: 'Order status (read model)' })
  @ApiParam({ name: 'orderId' })
  @ApiResponse({ status: 404, description: 'Unknown order' })
  async getOrder(@Param('orderId', new ParseSafeIdPipe()) orderId: string) {
    const order = await this.orders.getOrder(orderId);
    if (!order) throw new NotFoundException('order not found');
    return order;
  }
}
