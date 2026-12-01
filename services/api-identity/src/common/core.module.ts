import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import type { Pool } from 'pg';
import { AppConfig, CONFIG, loadConfig } from './config';
import { createPool, DB_POOL } from './database';

// CoreModule provides the configuration and the identity_svc pool to every
// module, and closes the pool on shutdown.
@Global()
@Module({
  providers: [
    { provide: CONFIG, useFactory: (): AppConfig => loadConfig() },
    { provide: DB_POOL, inject: [CONFIG], useFactory: (config: AppConfig): Pool => createPool(config.db) },
  ],
  exports: [CONFIG, DB_POOL],
})
export class CoreModule implements OnApplicationShutdown {
  constructor(@Inject(DB_POOL) private readonly pool: Pool) {}

  async onApplicationShutdown(): Promise<void> {
    await this.pool.end();
  }
}
