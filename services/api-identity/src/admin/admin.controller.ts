import { Controller, Get, Headers, Param, Post, Query, Res } from '@nestjs/common';
import type { Response } from 'express';
import { relay } from '../clients/order-service/relay';
import { ExceptionsQueryDto } from '../common/dto';
import { OrderIdPipe } from '../common/order-id.pipe';
import { Roles } from '../guards/roles.decorator';
import { AdminService } from './admin.service';

@Controller('admin')
export class AdminController {
  constructor(private readonly admin: AdminService) {}

  @Get('exceptions')
  @Roles('support', 'ops_admin')
  async exceptions(
    @Headers('authorization') authorization: string | undefined,
    @Query() query: ExceptionsQueryDto,
    @Res() res: Response,
  ): Promise<void> {
    relay(res, await this.admin.exceptions(authorization, query.limit));
  }

  @Post('orders/:id/reconcile')
  @Roles('ops_admin')
  async reconcile(
    @Headers('authorization') authorization: string | undefined,
    @Param('id', OrderIdPipe) id: string,
    @Res() res: Response,
  ): Promise<void> {
    relay(res, await this.admin.reconcile(authorization, id));
  }
}
