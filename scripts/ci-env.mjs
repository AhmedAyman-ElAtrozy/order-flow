#!/usr/bin/env node
// Task 32: export the test suites' environment from .env (written by init-env.mjs), the way
// dev.ps1 test / test-gateway / test-inventory / test-payment-adapter set it on Windows.
//
//   node scripts/ci-env.mjs --mask                # prints ::add-mask:: for every secret (to the log)
//   node scripts/ci-env.mjs >> "$GITHUB_ENV"     # then exports the values (to the env file only)
//
// Run --mask FIRST: the runner then hides those values in every later log line.
import { readFileSync } from 'node:fs';
import { join, resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const env = Object.fromEntries(readFileSync(join(ROOT, '.env'), 'utf8').split(/\r?\n/)
  .map((l) => /^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$/.exec(l)).filter(Boolean).map((m) => [m[1], m[2].trim()]));
const port = env.POSTGRES_HOST_PORT || '5433';
const out = {
  ORDERFLOW_INTEGRATION: 'require',
  ORDERS_DB_PASSWORD: env.ORDERS_DB_PASSWORD, ORDERS_DB_PORT: port,
  IDENTITY_DB_PASSWORD: env.IDENTITY_DB_PASSWORD, IDENTITY_DB_PORT: port,
  INVENTORY_DB_PASSWORD: env.INVENTORY_DB_PASSWORD, INVENTORY_DB_PORT: port,
  PAYMENTS_DB_PASSWORD: env.PAYMENTS_DB_PASSWORD, PAYMENTS_DB_PORT: port,
  PAYMENT_SERVICE_TOKEN: env.PAYMENT_SERVICE_TOKEN, PAYMENT_CALLBACK_SECRET: env.PAYMENT_CALLBACK_SECRET,
  REDIS_PASSWORD: env.REDIS_PASSWORD,
  JWT_PRIVATE_KEY_PATH: join(ROOT, 'keys', 'private.pem'),
};
for (const n of ['ALICE', 'BOB', 'SAM', 'OLGA']) out[`IDENTITY_SEED_PASSWORD_${n}`] = env[`IDENTITY_SEED_PASSWORD_${n}`];
const secret = (k) => /PASSWORD|SECRET|TOKEN/.test(k);
for (const [k, v] of Object.entries(out)) {
  if (!v) { console.error(`ci-env: ${k} is empty (run node scripts/init-env.mjs first)`); process.exit(1); }
}
if (process.argv.includes('--mask')) {
  for (const [k, v] of Object.entries(out)) if (secret(k)) console.log(`::add-mask::${v}`);
} else {
  for (const [k, v] of Object.entries(out)) console.log(`${k}=${v}`);
}
