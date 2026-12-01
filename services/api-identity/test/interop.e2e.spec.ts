import { randomUUID } from 'node:crypto';
import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { bootApp, seedUser } from './helpers';

// Proves the Go Orchestrator accepts a token issued by this gateway: same
// key pair, RS256, iss=orderflow-api-identity, aud=orderflow. Needs a running
// Orchestrator:
//   .\scripts\dev.ps1 run-orchestrator        (terminal 1)
//   .\scripts\dev.ps1 test-gateway -Interop   (terminal 2)
// Without ORCHESTRATOR_BASE_URL the test is skipped, unless
// GATEWAY_INTEROP=require, in which case it fails.
const base = process.env.ORCHESTRATOR_BASE_URL;
const required = process.env.GATEWAY_INTEROP === 'require';
const maybe = base ? describe : describe.skip;

if (!base && required) {
  throw new Error('GATEWAY_INTEROP=require but ORCHESTRATOR_BASE_URL is not set');
}

maybe('interop: the Go Orchestrator accepts gateway-issued tokens', () => {
  let app: INestApplication;

  beforeAll(async () => {
    app = await bootApp();
  });
  afterAll(async () => {
    await app.close();
  });

  it('GET /orders/{random uuid} with a gateway token returns 404 (authenticated), not 401', async () => {
    const alice = seedUser('alice');
    const login = await request(app.getHttpServer()).post('/auth/login').send({ username: 'alice', password: alice.password });
    expect(login.status).toBe(200);

    const id = randomUUID();
    const withToken = await fetch(`${base}/orders/${id}`, {
      headers: { Authorization: `Bearer ${login.body.accessToken as string}` },
    });
    const body = (await withToken.json()) as Record<string, unknown>;
    // eslint-disable-next-line no-console
    console.log(`orchestrator GET /orders/${id} with gateway token -> ${withToken.status} ${JSON.stringify(body)}`);
    expect(withToken.status).toBe(404);
    expect(body.error).toBe('NOT_FOUND');

    // Control: the same request without a token is a 401, so the 404 above
    // really means "token accepted, order not found".
    const without = await fetch(`${base}/orders/${id}`);
    expect(without.status).toBe(401);
  });
});
