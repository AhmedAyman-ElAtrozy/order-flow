import { Module } from '@nestjs/common';
import { OrderServiceModule } from '../clients/order-service/order-service.module';
import { OrdersController } from './orders.controller';
import { OrdersService } from './orders.service';

@Module({
  imports: [OrderServiceModule],
  controllers: [OrdersController],
  providers: [OrdersService],
})
export class OrdersModule {}
