import { randomUUID } from 'node:crypto';
import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { bootApp, claims, rs256, seedUser } from './helpers';

// Real Redis (compose, 127.0.0.1:6379). Each app gets its own key prefix so
// runs never share buckets.
describe('rate limit: Redis token bucket', () => {
  let app: INestApplication;
  const http = () => request(app.getHttpServer());

  beforeAll(async () => {
    if (!process.env.REDIS_PASSWORD) throw new Error('REDIS_PASSWORD is not set: run .\\scripts\\dev.ps1 test-gateway');
    app = await bootApp(undefined, {
      RATE_LIMIT_KEY_PREFIX: `rl-test-${randomUUID()}`,
      RATE_LIMIT_USER_CAPACITY: '3',
      RATE_LIMIT_USER_REFILL_PER_SEC: '0.05', // one token per 20 s
      RATE_LIMIT_LOGIN_CAPACITY: '2',
      RATE_LIMIT_LOGIN_REFILL_PER_SEC: '0.05',
    });
  });
  afterAll(async () => {
    await app.close();
  });

  it('returns 429 RATE_LIMITED with Retry-After once a user bucket is empty; other users are unaffected', async () => {
    const user1 = rs256(claims({ sub: randomUUID() }));
    const user2 = rs256(claims({ sub: randomUUID() }));
    const statuses: number[] = [];
    for (let i = 0; i < 4; i++) statuses.push((await http().get('/probe/any').set('Authorization', `Bearer ${user1}`)).status);
    expect(statuses).toEqual([200, 200, 200, 429]);

    const limited = await http().get('/probe/any').set('Authorization', `Bearer ${user1}`);
    expect(limited.status).toBe(429);
    expect(limited.body).toEqual({
      error: 'RATE_LIMITED',
      message: 'too many requests, retry later',
      correlationId: limited.headers['x-correlation-id'],
    });
    const retryAfter = Number(limited.headers['retry-after']);
    expect(Number.isInteger(retryAfter)).toBe(true);
    expect(retryAfter).toBeGreaterThanOrEqual(1);
    expect(retryAfter).toBeLessThanOrEqual(20);

    expect((await http().get('/probe/any').set('Authorization', `Bearer ${user2}`)).status).toBe(200);
  });

  it('limits login per client IP, before the password is checked', async () => {
    const alice = seedUser('alice');
    const statuses: number[] = [];
    for (let i = 0; i < 3; i++) {
      statuses.push((await http().post('/auth/login').send({ username: 'alice', password: alice.password })).status);
    }
    expect(statuses).toEqual([200, 200, 429]);
  });
});

describe('rate limit: Redis down fails OPEN', () => {
  let app: INestApplication;
  let lines: string[] = [];
  let spy: jest.SpyInstance;

  beforeAll(async () => {
    app = await bootApp(undefined, {
      REDIS_PORT: '6399', // nothing listens here
      RATE_LIMIT_KEY_PREFIX: `rl-test-${randomUUID()}`,
      RATE_LIMIT_USER_CAPACITY: '1',
      RATE_LIMIT_USER_REFILL_PER_SEC: '0.001',
    });
  });
  afterAll(async () => {
    await app.close();
  });
  beforeEach(() => {
    lines = [];
    spy = jest.spyOn(process.stdout, 'write').mockImplementation((chunk: string | Uint8Array) => {
      lines.push(typeof chunk === 'string' ? chunk : Buffer.from(chunk).toString('utf8'));
      return true;
    });
  });
  afterEach(() => spy.mockRestore());

  it('allows every request (capacity 1 would otherwise block the 2nd) and logs a warning', async () => {
    const token = rs256(claims({ sub: randomUUID() }));
    const t0 = Date.now();
    const statuses: number[] = [];
    for (let i = 0; i < 5; i++) {
      statuses.push((await request(app.getHttpServer()).get('/probe/any').set('Authorization', `Bearer ${token}`)).status);
    }
    expect(statuses).toEqual([200, 200, 200, 200, 200]);
    expect(Date.now() - t0).toBeLessThan(2000); // fails fast, no waiting on Redis

    const warn = lines
      .join('')
      .split('\n')
      .filter((l) => l.includes('rate_limit_fail_open'))
      .map((l) => JSON.parse(l) as Record<string, unknown>);
    expect(warn.length).toBeGreaterThanOrEqual(1);
    expect(warn[0].level).toBe('warn');
    expect(warn[0].correlationId).toBeDefined();
  });
});
