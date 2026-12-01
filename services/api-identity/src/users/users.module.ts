import { Inject, Module, OnModuleInit } from '@nestjs/common';
import type { Pool } from 'pg';
import { DB_POOL } from '../common/database';
import { logger } from '../common/logger';
import { migrate } from './migrations';
import { UsersRepository } from './users.repository';

@Module({
  providers: [UsersRepository],
  exports: [UsersRepository],
})
export class UsersModule implements OnModuleInit {
  constructor(@Inject(DB_POOL) private readonly pool: Pool) {}

  // Migrations run at startup, as identity_svc, before the app listens.
  async onModuleInit(): Promise<void> {
    const applied = await migrate(this.pool);
    if (applied.length > 0) logger.info({ applied }, 'identity migrations applied');
  }
}
