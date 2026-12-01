import 'reflect-metadata';
import { createPrivateKey, generateKeyPairSync, KeyObject, sign } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { Controller, Get, INestApplication, Module, Type } from '@nestjs/common';
import type { Pool } from 'pg';
import request from 'supertest';
import { createApp } from '../src/app.factory';
import { AppModule } from '../src/app.module';
import { loadConfig } from '../src/common/config';
import { createPool } from '../src/common/database';
import { Roles } from '../src/guards/roles.decorator';
import { migrate } from '../src/users/migrations';
import { SEED_USERS, seedPasswords, seedUsers } from '../src/users/seed';

export const REPO_ROOT = resolve(__dirname, '..', '..', '..');
export const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

// requireTestEnv: the integration tests run against the real compose
// Postgres as identity_svc. Without the password they fail loudly instead of
// silently skipping. dev.ps1 test-gateway sets everything from .env.
export function requireTestEnv(): void {
  if (!process.env.IDENTITY_DB_PASSWORD) {
    throw new Error('IDENTITY_DB_PASSWORD is not set: run the tests with .\\scripts\\dev.ps1 test-gateway');
  }
  process.env.JWT_PRIVATE_KEY_PATH ??= resolve(REPO_ROOT, 'keys', 'private.pem');
}

export function seedUser(username: string) {
  const u = SEED_USERS.find((s) => s.username === username);
  if (!u) throw new Error(`no seed user ${username}`);
  const password = process.env[u.passwordEnv];
  if (!password) throw new Error(`${u.passwordEnv} not set`);
  return { ...u, password };
}

export async function withPool<T>(fn: (pool: Pool) => Promise<T>): Promise<T> {
  requireTestEnv();
  const pool = createPool(loadConfig().db);
  try {
    return await fn(pool);
  } finally {
    await pool.end();
  }
}

export async function seedAll(): Promise<void> {
  await withPool(async (pool) => {
    await migrate(pool);
    await seedUsers(pool, seedPasswords(process.env));
  });
}

// ProbeController exists only in tests: protected routes to exercise the
// global guards before the order routes exist.
@Controller('probe')
class ProbeController {
  @Get('ops')
  @Roles('ops_admin')
  ops() {
    return { ok: true };
  }

  @Get('any')
  @Roles('customer', 'support', 'ops_admin')
  any() {
    return { ok: true };
  }

  @Get('noroles')
  noRoles() {
    return { ok: true };
  }

  @Get('boom')
  @Roles('customer', 'support', 'ops_admin')
  boom(): never {
    throw new Error('secret internal detail');
  }
}

@Module({ imports: [AppModule], controllers: [ProbeController] })
class ProbeAppModule {}

// Test defaults: rate limits high enough that only the rate-limit tests hit
// them, and an Orchestrator URL nothing listens on unless a test sets one.
const TEST_ENV_DEFAULTS: Record<string, string> = {
  RATE_LIMIT_USER_CAPACITY: '100000',
  RATE_LIMIT_USER_REFILL_PER_SEC: '100000',
  RATE_LIMIT_LOGIN_CAPACITY: '100000',
  RATE_LIMIT_LOGIN_REFILL_PER_SEC: '100000',
  ORCHESTRATOR_BASE_URL: 'http://127.0.0.1:9',
};

// bootApp builds the real app. `env` overrides apply only while the app's
// configuration is created (it is read once, at module creation), so test
// files cannot leak settings into each other.
export async function bootApp(
  root: Type<unknown> = ProbeAppModule,
  env: Record<string, string> = {},
): Promise<INestApplication> {
  requireTestEnv();
  await seedAll();
  const values: Record<string, string> = { ...TEST_ENV_DEFAULTS, ...env };
  const saved: Record<string, string | undefined> = {};
  for (const [k, v] of Object.entries(values)) {
    saved[k] = process.env[k];
    // An explicit override always wins; a default never replaces a value
    // the runner set (e.g. ORCHESTRATOR_BASE_URL for the interop test).
    if (k in env || process.env[k] === undefined) process.env[k] = v;
  }
  try {
    return await createApp(root);
  } finally {
    for (const [k, v] of Object.entries(saved)) {
      if (v === undefined) delete process.env[k];
      else process.env[k] = v;
    }
  }
}

export { ProbeAppModule };

export async function login(app: INestApplication, username: string): Promise<string> {
  const res = await request(app.getHttpServer())
    .post('/auth/login')
    .send({ username, password: seedUser(username).password });
  if (res.status !== 200) throw new Error(`login ${username} failed: ${res.status}`);
  return (res.body as { accessToken: string }).accessToken;
}

// --- token crafting for negative tests ----------------------------------

export function gatewayPrivateKey(): KeyObject {
  requireTestEnv();
  return createPrivateKey(readFileSync(process.env.JWT_PRIVATE_KEY_PATH as string, 'utf8'));
}

export function otherPrivateKey(): KeyObject {
  return generateKeyPairSync('rsa', { modulusLength: 2048 }).privateKey;
}

const b64 = (v: unknown) => Buffer.from(JSON.stringify(v)).toString('base64url');

export function claims(overrides: Record<string, unknown> = {}): Record<string, unknown> {
  const now = Math.floor(Date.now() / 1000);
  return {
    sub: SEED_USERS[0].id,
    role: 'customer',
    iss: 'orderflow-api-identity',
    aud: 'orderflow',
    iat: now,
    exp: now + 300,
    ...overrides,
  };
}

export function rs256(payload: Record<string, unknown>, key: KeyObject = gatewayPrivateKey()): string {
  const input = `${b64({ alg: 'RS256', typ: 'JWT' })}.${b64(payload)}`;
  return `${input}.${sign('sha256', Buffer.from(input), key).toString('base64url')}`;
}

export function decodePart(token: string, index: 0 | 1): Record<string, unknown> {
  const part = token.split('.')[index] ?? '';
  return JSON.parse(Buffer.from(part, 'base64url').toString('utf8')) as Record<string, unknown>;
}
