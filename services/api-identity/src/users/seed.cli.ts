// DEV ONLY: node dist/users/seed.cli.js
// Applies migrations, then creates or updates the four synthetic users from
// IDENTITY_SEED_PASSWORD_* env vars. Run by .\scripts\dev.ps1 run-gateway and
// test-gateway. Never logs a password or a hash.
import { loadConfig } from '../common/config';
import { createPool } from '../common/database';
import { logger } from '../common/logger';
import { migrate } from './migrations';
import { seedPasswords, seedUsers } from './seed';

async function main(): Promise<void> {
  const config = loadConfig();
  const passwords = seedPasswords(process.env);
  const pool = createPool(config.db);
  try {
    const migrated = await migrate(pool);
    const written = await seedUsers(pool, passwords);
    logger.info({ migrated, written }, 'seed done');
  } finally {
    await pool.end();
  }
}

main().catch((err: unknown) => {
  logger.error({ err: err instanceof Error ? err.message : String(err) }, 'seed failed');
  process.exitCode = 1;
});
