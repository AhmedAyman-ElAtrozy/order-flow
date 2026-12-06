import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { bootApp, claims, rs256, seedUser, UUID_RE } from './helpers';

// Captures everything the gateway writes to stdout (pino writes there) while
// a set of requests runs, then checks that no secret appears anywhere.
describe('logging: no secret, password or token is ever logged', () => {
  let app: INestApplication;
  let lines: string[] = [];
  let spy: jest.SpyInstance;

  beforeAll(async () => {
    app = await bootApp();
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

  it('logs JSON lines with correlationId and never the password, token or hash', async () => {
    const alice = seedUser('alice');
    const http = () => request(app.getHttpServer());

    const ok = await http().post('/auth/login').send({ username: 'alice', password: alice.password });
    const token: string = ok.body.accessToken;
    await http().post('/auth/login').send({ username: 'alice', password: 'wrong-password-123' });
    await http().post('/auth/login').send({ username: 'ghost', password: 'ghost-password-456' });
    await http().post('/auth/login').send({ username: 'alice', password: 'leak-me-789', extra: 1 });
    await http().get('/probe/any').set('Authorization', `Bearer ${token}`);
    const forged = rs256(claims({ iss: 'evil' }));
    await http().get('/probe/any').set('Authorization', `Bearer ${forged}`);

    const out = lines.join('');
    expect(out.length).toBeGreaterThan(0);
    for (const secret of [
      alice.password,
      'wrong-password-123',
      'ghost-password-456',
      'leak-me-789',
      token,
      token.split('.')[2], // the signature alone
      forged,
      '$argon2id$',
      'Bearer ',
      process.env.IDENTITY_DB_PASSWORD!,
    ]) {
      expect(out).not.toContain(secret);
    }

    // Every request line is JSON and carries a correlationId.
    const requestLines = out
      .split('\n')
      .filter((l) => l.trim())
      .map((l) => JSON.parse(l) as Record<string, unknown>)
      .filter((l) => l.message === 'request');
    expect(requestLines).toHaveLength(6);
    for (const l of requestLines) {
      expect(l.correlationId).toMatch(UUID_RE);
      expect(l.service).toBe('api-identity');
    }
    // Lines written inside a request (login, auth) carry it too, via the mixin.
    const loginLines = out
      .split('\n')
      .filter((l) => l.includes('"login_'))
      .map((l) => JSON.parse(l) as Record<string, unknown>);
    expect(loginLines.length).toBe(3);
    for (const l of loginLines) expect(l.correlationId).toMatch(UUID_RE);
  });
});
