import { Module } from '@nestjs/common';
import { OrderServiceClient } from './order-service.client';

// One OrderServiceClient (one undici connection pool) shared by the orders
// and admin modules.
@Module({
  providers: [OrderServiceClient],
  exports: [OrderServiceClient],
})
export class OrderServiceModule {}
