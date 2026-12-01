import { Module } from '@nestjs/common';
import { AdminModule } from './admin/admin.module';
import { AuthModule } from './auth/auth.module';
import { CoreModule } from './common/core.module';
import { OrdersModule } from './orders/orders.module';

@Module({
  imports: [CoreModule, AuthModule, OrdersModule, AdminModule],
})
export class AppModule {}
