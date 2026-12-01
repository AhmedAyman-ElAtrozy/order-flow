import { createPublicKey, verify } from 'node:crypto';
import { readFileSync } from 'node:fs';
import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { bootApp, decodePart, seedUser, UUID_RE } from './helpers';

describe('POST /auth/login', () => {
  let app: INestApplication;
  const http = () => request(app.getHttpServer());

  beforeAll(async () => {
    app = await bootApp();
  });
  afterAll(async () => {
    await app.close();
  });

  it('returns an RS256 token with the contract claims for valid credentials', async () => {
    const alice = seedUser('alice');
    const res = await http().post('/auth/login').send({ username: 'alice', password: alice.password });

    expect(res.status).toBe(200);
    expect(Object.keys(res.body).sort()).toEqual(['accessToken', 'expiresIn', 'tokenType']);
    expect(res.body.tokenType).toBe('Bearer');
    expect(res.body.expiresIn).toBe(900);

    const token: string = res.body.accessToken;
    expect(decodePart(token, 0)).toEqual({ alg: 'RS256', typ: 'JWT' });
    const c = decodePart(token, 1);
    expect(Object.keys(c).sort()).toEqual(['aud', 'exp', 'iat', 'iss', 'role', 'sub']);
    expect(c.sub).toBe(alice.id);
    expect(c.role).toBe('customer');
    expect(c.iss).toBe('orderflow-api-identity');
    expect(c.aud).toBe('orderflow');
    expect(c.exp).toBe((c.iat as number) + 900);
    expect(Math.abs((c.iat as number) - Date.now() / 1000)).toBeLessThan(10);

    // The signature verifies with keys/public.pem, the key the Orchestrator uses.
    const publicKey = createPublicKey(readFileSync(process.env.JWT_PRIVATE_KEY_PATH!.replace('private.pem', 'public.pem')));
    const [h, p, s] = token.split('.') as [string, string, string];
    expect(verify('sha256', Buffer.from(`${h}.${p}`), publicKey, Buffer.from(s, 'base64url'))).toBe(true);
  });

  it.each([
    ['alice', 'customer'],
    ['bob', 'customer'],
    ['sam', 'support'],
    ['olga', 'ops_admin'],
  ])('logs in seed user %s with role %s', async (username, role) => {
    const u = seedUser(username);
    const res = await http().post('/auth/login').send({ username, password: u.password });
    expect(res.status).toBe(200);
    const c = decodePart(res.body.accessToken, 1);
    expect(c.role).toBe(role);
    expect(c.sub).toBe(u.id);
  });

  it('returns the SAME 401 body for a wrong password and for an unknown user', async () => {
    const wrong = await http().post('/auth/login').send({ username: 'alice', password: 'not-the-password' });
    const unknown = await http().post('/auth/login').send({ username: 'nobody-here', password: 'not-the-password' });

    for (const res of [wrong, unknown]) {
      expect(res.status).toBe(401);
      expect(Object.keys(res.body).sort()).toEqual(['correlationId', 'error', 'message']);
      expect(res.body.correlationId).toBe(res.headers['x-correlation-id']);
    }
    const strip = (b: Record<string, unknown>) => ({ ...b, correlationId: undefined });
    expect(strip(wrong.body)).toEqual(strip(unknown.body));
    expect(wrong.body.error).toBe('INVALID_CREDENTIALS');
    expect(wrong.headers['content-type']).toBe(unknown.headers['content-type']);
  });

  it('takes similar time for an unknown user and a wrong password (dummy hash)', async () => {
    const time = async (username: string) => {
      const t0 = process.hrtime.bigint();
      const res = await http().post('/auth/login').send({ username, password: 'not-the-password' });
      expect(res.status).toBe(401);
      return Number(process.hrtime.bigint() - t0) / 1e6;
    };
    const known: number[] = [];
    const unknown: number[] = [];
    await time('alice'); // warm-up
    for (let i = 0; i < 8; i++) {
      known.push(await time('alice'));
      unknown.push(await time(`ghost-${i}`));
    }
    const median = (xs: number[]) => [...xs].sort((a, b) => a - b)[Math.floor(xs.length / 2)];
    const ratio = median(unknown) / median(known);
    // Without the dummy hash an unknown user returns ~50x faster (no argon2).
    expect(ratio).toBeGreaterThan(0.6);
    expect(ratio).toBeLessThan(1.6);
    // eslint-disable-next-line no-console
    console.log(`login timing: wrong password median ${median(known).toFixed(1)} ms, unknown user median ${median(unknown).toFixed(1)} ms, ratio ${ratio.toFixed(2)}`);
  });

  it.each([
    ['missing password', { username: 'alice' }],
    ['missing username', { password: 'x' }],
    ['extra field', { username: 'alice', password: 'x', role: 'ops_admin' }],
    ['number username', { username: 42, password: 'x' }],
    ['empty username', { username: '', password: 'x' }],
    ['password too long', { username: 'alice', password: 'x'.repeat(257) }],
    ['array body', [{ username: 'alice', password: 'x' }]],
    ['empty object', {}],
  ])('returns 400 VALIDATION_FAILED for %s', async (_name, body) => {
    const res = await http().post('/auth/login').send(body);
    expect(res.status).toBe(400);
    expect(Object.keys(res.body).sort()).toEqual(['correlationId', 'error', 'message']);
    expect(res.body.error).toBe('VALIDATION_FAILED');
  });

  it('returns 400 for malformed JSON and for a body over 64 KiB', async () => {
    const bad = await http().post('/auth/login').set('Content-Type', 'application/json').send('{"username": "alice",');
    expect(bad.status).toBe(400);
    expect(bad.body.error).toBe('VALIDATION_FAILED');
    expect(bad.body.correlationId).toMatch(UUID_RE);

    const big = await http()
      .post('/auth/login')
      .send({ username: 'alice', password: 'x'.repeat(70 * 1024) });
    expect(big.status).toBe(400);
    expect(big.body.error).toBe('VALIDATION_FAILED');
  });

  it('names the offending field for an unknown property', async () => {
    const res = await http().post('/auth/login').send({ username: 'alice', password: 'x', role: 'ops_admin' });
    expect(res.body.message).toContain('role');
  });

  it('always generates its own X-Correlation-Id and ignores the client value', async () => {
    const res = await http()
      .post('/auth/login')
      .set('X-Correlation-Id', '11111111-1111-4111-8111-111111111111')
      .send({ username: 'alice' });
    const id = res.headers['x-correlation-id'];
    expect(id).toMatch(UUID_RE);
    expect(id).not.toBe('11111111-1111-4111-8111-111111111111');
    expect(res.body.correlationId).toBe(id);
  });

  it('returns 404 NOT_FOUND in the contract shape for an unknown route', async () => {
    const res = await http().post('/auth/logout').send({});
    // Nest routes before guards run, so an unknown route is a plain 404.
    expect(res.status).toBe(404);
    expect(res.body.error).toBe('NOT_FOUND');
    expect(Object.keys(res.body).sort()).toEqual(['correlationId', 'error', 'message']);
  });
});
