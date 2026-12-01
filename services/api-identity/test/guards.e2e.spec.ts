import { createHmac, createPublicKey } from 'node:crypto';
import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { bootApp, claims, gatewayPrivateKey, otherPrivateKey, rs256, seedUser } from './helpers';

const b64 = (v: unknown) => Buffer.from(JSON.stringify(v)).toString('base64url');

describe('JwtAuthGuard and RolesGuard', () => {
  let app: INestApplication;
  const http = () => request(app.getHttpServer());
  const get = (path: string, token?: string) => {
    const r = http().get(path);
    return token === undefined ? r : r.set('Authorization', `Bearer ${token}`);
  };

  beforeAll(async () => {
    app = await bootApp();
  });
  afterAll(async () => {
    await app.close();
  });

  const now = () => Math.floor(Date.now() / 1000);

  // Each of these must be a 401 with the SAME body (minus correlationId).
  const rejected: Array<[string, () => string]> = [
    ['expired', () => rs256(claims({ iat: now() - 3600, exp: now() - 1800 }))],
    ['forged (signed by another RSA key)', () => rs256(claims(), otherPrivateKey())],
    ['alg=none, empty signature', () => `${b64({ alg: 'none', typ: 'JWT' })}.${b64(claims())}.`],
    ['alg=none, junk signature', () => `${b64({ alg: 'none', typ: 'JWT' })}.${b64(claims())}.AAAA`],
    [
      'HS256 signed with the public key as secret (alg confusion)',
      () => {
        const pub = createPublicKey(gatewayPrivateKey()).export({ type: 'spki', format: 'pem' });
        const input = `${b64({ alg: 'HS256', typ: 'JWT' })}.${b64(claims())}`;
        return `${input}.${createHmac('sha256', pub).update(input).digest('base64url')}`;
      },
    ],
    ['wrong issuer', () => rs256(claims({ iss: 'someone-else' }))],
    ['wrong audience', () => rs256(claims({ aud: 'not-orderflow' }))],
    ['audience array without orderflow', () => rs256(claims({ aud: ['a', 'b'] }))],
    ['missing exp', () => rs256(claims({ exp: undefined }))],
    ['unknown role', () => rs256(claims({ role: 'root' }))],
    ['sub not a UUID', () => rs256(claims({ sub: 'alice' }))],
    ['not yet valid (nbf in the future)', () => rs256(claims({ nbf: now() + 600 }))],
    [
      'payload tampered after signing (role upgraded)',
      () => {
        const [h, , s] = rs256(claims()).split('.');
        return `${h}.${b64(claims({ role: 'ops_admin' }))}.${s}`;
      },
    ],
    ['garbage', () => 'not.a.jwt'],
    ['two segments', () => 'aaa.bbb'],
  ];

  it('rejects a missing Authorization header with 401', async () => {
    const res = await get('/probe/any');
    expect(res.status).toBe(401);
    expect(res.body.error).toBe('UNAUTHENTICATED');
  });

  it('rejects a non-Bearer scheme with 401', async () => {
    const res = await http().get('/probe/any').set('Authorization', `Basic ${Buffer.from('alice:x').toString('base64')}`);
    expect(res.status).toBe(401);
  });

  it.each(rejected)('rejects a token that is %s with 401', async (_name, make) => {
    const res = await get('/probe/any', make());
    expect(res.status).toBe(401);
    expect(res.body).toEqual({ error: 'UNAUTHENTICATED', message: 'missing or invalid token', correlationId: res.headers['x-correlation-id'] });
  });

  it('accepts a valid token, an audience array containing orderflow, and exp within the 30 s leeway', async () => {
    expect((await get('/probe/any', rs256(claims()))).status).toBe(200);
    expect((await get('/probe/any', rs256(claims({ aud: ['x', 'orderflow'] })))).status).toBe(200);
    expect((await get('/probe/any', rs256(claims({ exp: now() - 5 })))).status).toBe(200);
  });

  it('returns 403 FORBIDDEN for a valid token with the wrong role', async () => {
    for (const role of ['customer', 'support']) {
      const res = await get('/probe/ops', rs256(claims({ role })));
      expect(res.status).toBe(403);
      expect(res.body.error).toBe('FORBIDDEN');
    }
    expect((await get('/probe/ops', rs256(claims({ role: 'ops_admin' })))).status).toBe(200);
  });

  it('denies (403) an authenticated route that declares no roles: fail closed', async () => {
    const res = await get('/probe/noroles', rs256(claims()));
    expect(res.status).toBe(403);
  });

  it('accepts tokens issued by POST /auth/login and applies their role', async () => {
    const login = async (username: string) =>
      (await http().post('/auth/login').send({ username, password: seedUser(username).password })).body.accessToken as string;
    expect((await get('/probe/ops', await login('olga'))).status).toBe(200);
    expect((await get('/probe/ops', await login('sam'))).status).toBe(403);
    expect((await get('/probe/any', await login('bob'))).status).toBe(200);
  });

  it('maps an unexpected error to 500 INTERNAL without leaking its message', async () => {
    const res = await get('/probe/boom', rs256(claims()));
    expect(res.status).toBe(500);
    expect(res.body).toEqual({ error: 'INTERNAL', message: 'internal error', correlationId: res.headers['x-correlation-id'] });
    expect(JSON.stringify(res.body)).not.toContain('secret internal detail');
  });
});
