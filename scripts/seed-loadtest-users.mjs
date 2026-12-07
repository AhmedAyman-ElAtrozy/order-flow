// Task 29: seed 25 synthetic load-test CUSTOMERS loadtest-01 .. loadtest-25 into the DEV
// database only (identity.users), so the k6 load spreads over many users and the gateway's
// per-user rate limit (burst 30, 5/s) is not what the baseline measures.
//
// The password comes from LOADTEST_PASSWORD (.env, falling back to .env.example like dev.ps1);
// it is never hard-coded here. The hash is made with the gateway's own argon2id settings
// (services/api-identity/dist/users/password.js), so a login costs exactly what a real login
// costs. Idempotent: an existing user gets the current password hash.
//
//   node scripts/seed-loadtest-users.mjs [--count 25]
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { ROOT, readDevEnv, sql } from './security/lib.mjs';

const at = process.argv.indexOf('--count');
const count = at > 0 ? Number(process.argv[at + 1]) : 25;
const env = readDevEnv();
const password = process.env.LOADTEST_PASSWORD || env.LOADTEST_PASSWORD;
if (!password || password.length < 12) {
  console.error('LOADTEST_PASSWORD is missing or shorter than 12 characters (.env or .env.example)');
  process.exit(2);
}
const gw = join(ROOT, 'services', 'api-identity');
const require = createRequire(join(gw, 'package.json'));
const { hashPassword } = require(join(gw, 'dist', 'users', 'password.js')); // built by dev.ps1 / Build-Services

const rows = [];
for (let i = 1; i <= count; i++) {
  const username = `loadtest-${String(i).padStart(2, '0')}`;
  const hash = await hashPassword(password);
  if (!/^\$argon2id\$[A-Za-z0-9$=,+/.-]+$/.test(hash)) throw new Error('unexpected hash format');
  rows.push(`('${username}', '${hash}', 'customer')`);
}
sql(env, `INSERT INTO identity.users (username, password_hash, role) VALUES ${rows.join(', ')}
          ON CONFLICT (username) DO UPDATE SET password_hash = EXCLUDED.password_hash, role = 'customer';`);
const n = sql(env, `SELECT count(*) FROM identity.users WHERE username LIKE 'loadtest-%' AND role = 'customer';`)[0][0];
console.log(`seeded ${count} load-test customers (identity.users has ${n} loadtest-* customers)`);
