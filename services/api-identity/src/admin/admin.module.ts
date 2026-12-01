import { Module } from '@nestjs/common';
import { OrderServiceModule } from '../clients/order-service/order-service.module';
import { AdminController } from './admin.controller';
import { AdminService } from './admin.service';

@Module({
  imports: [OrderServiceModule],
  controllers: [AdminController],
  providers: [AdminService],
})
export class AdminModule {}
