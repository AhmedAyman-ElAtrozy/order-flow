import { Global, Inject, Module, OnApplicationShutdown } from '@nestjs/common';
import type { Pool } from 'pg';
import { AppConfig, CONFIG, loadConfig } from './config';
import { createPool, DB_POOL } from './database';
import { createRedis, REDIS, type RateLimitRedis } from './redis';

// CoreModule provides the configuration, the identity_svc pool and the Redis
// client (rate limiting only, rule 15) to every module, and closes them on
// shutdown.
@Global()
@Module({
  providers: [
    { provide: CONFIG, useFactory: (): AppConfig => loadConfig() },
    { provide: DB_POOL, inject: [CONFIG], useFactory: (config: AppConfig): Pool => createPool(config.db) },
    { provide: REDIS, inject: [CONFIG], useFactory: (config: AppConfig): RateLimitRedis => createRedis(config.redis) },
  ],
  exports: [CONFIG, DB_POOL, REDIS],
})
export class CoreModule implements OnApplicationShutdown {
  constructor(
    @Inject(DB_POOL) private readonly pool: Pool,
    @Inject(REDIS) private readonly redis: RateLimitRedis,
  ) {}

  async onApplicationShutdown(): Promise<void> {
    this.redis.disconnect();
    await this.pool.end();
  }
}
