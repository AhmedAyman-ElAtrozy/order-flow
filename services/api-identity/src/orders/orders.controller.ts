import { Body, Controller, Get, Headers, Param, Post, Res, UseGuards } from '@nestjs/common';
import type { Response } from 'express';
import { relay } from '../clients/order-service/relay';
import { CreateOrderDto } from '../common/dto';
import { OrderIdPipe } from '../common/order-id.pipe';
import { IdempotencyKeyGuard } from '../guards/idempotency-key.guard';
import { Roles } from '../guards/roles.decorator';
import { OrdersService } from './orders.service';

// Roles follow contracts/http.md, "Roles and JWT". Ownership (a customer
// sees only their own orders, others get 404) is enforced by the
// Orchestrator from the same token.
@Controller('orders')
export class OrdersController {
  constructor(private readonly orders: OrdersService) {}

  @Post()
  @Roles('customer')
  @UseGuards(IdempotencyKeyGuard)
  async create(
    @Headers('authorization') authorization: string | undefined,
    @Headers('idempotency-key') idempotencyKey: string,
    @Body() body: CreateOrderDto,
    @Res() res: Response,
  ): Promise<void> {
    relay(res, await this.orders.create(authorization, idempotencyKey, body));
  }

  @Get(':id')
  @Roles('customer', 'support', 'ops_admin')
  async get(
    @Headers('authorization') authorization: string | undefined,
    @Param('id', OrderIdPipe) id: string,
    @Res() res: Response,
  ): Promise<void> {
    relay(res, await this.orders.get(authorization, id));
  }

  @Get(':id/history')
  @Roles('customer', 'support', 'ops_admin')
  async history(
    @Headers('authorization') authorization: string | undefined,
    @Param('id', OrderIdPipe) id: string,
    @Res() res: Response,
  ): Promise<void> {
    relay(res, await this.orders.history(authorization, id));
  }

  @Post(':id/cancel')
  @Roles('customer', 'ops_admin')
  async cancel(
    @Headers('authorization') authorization: string | undefined,
    @Param('id', OrderIdPipe) id: string,
    @Res() res: Response,
  ): Promise<void> {
    // 200 (cancelled), 202 (deferred, rule 13) or 409 INVALID_STATE, relayed
    // as the Orchestrator answers. Never retried (OrdersService.cancel).
    relay(res, await this.orders.cancel(authorization, id));
  }
}
