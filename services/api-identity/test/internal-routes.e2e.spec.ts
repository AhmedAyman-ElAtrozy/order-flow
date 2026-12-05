import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { bootApp, claims, rs256 } from './helpers';

// The adapter's signed callback goes to the Orchestrator directly, on the compose
// network (contracts/http.md: "internal only, never routed through the gateway").
// The public gateway must not expose that path in any way: with or without a
// token, signed or not, every method is a plain 404.
describe('internal routes are not reachable through the gateway', () => {
  let app: INestApplication;

  beforeAll(async () => {
    app = await bootApp();
  });
  afterAll(async () => {
    await app.close();
  });

  const path = '/internal/payment-callbacks';
  const body = {
    providerEventId: 'a4c6e8f0-2b4d-4f6a-8c0e-1a3c5e7f9b21',
    attemptId: '5e8a2c4f-7b1d-4f3a-9c6e-0d2b4f6a8c10',
    orderId: '7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14',
    status: 'CONFIRMED',
    occurredAt: '2026-12-05T10:15:36.500Z',
  };

  it.each([
    ['POST without a token', () => request(app.getHttpServer()).post(path).send(body)],
    [
      'POST with signature headers',
      () =>
        request(app.getHttpServer())
          .post(path)
          .set('X-OF-Timestamp', String(Math.floor(Date.now() / 1000)))
          .set('X-OF-Signature', 'a'.repeat(64))
          .send(body),
    ],
    ['POST with a valid ops_admin token', () => request(app.getHttpServer()).post(path).set('Authorization', `Bearer ${rs256(claims({ role: 'ops_admin' }))}`).send(body)],
    ['GET', () => request(app.getHttpServer()).get(path)],
  ])('%s is 404 NOT_FOUND', async (_name, send) => {
    const res = await send();
    expect(res.status).toBe(404);
    expect(res.body.error).toBe('NOT_FOUND');
    expect(Object.keys(res.body).sort()).toEqual(['correlationId', 'error', 'message']);
  });
});
