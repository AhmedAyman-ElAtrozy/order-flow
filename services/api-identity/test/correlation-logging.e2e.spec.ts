import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { FakeOrchestrator, ORDER_BODY, ORDER_ID } from './fake-orchestrator';
import { bootApp, login } from './helpers';

// Every log line written for a request carries its correlationId, and the
// orderId once known (from the path, or from the created order's body).
describe('logging: correlationId and orderId on every line', () => {
  const fake = new FakeOrchestrator();
  let app: INestApplication;
  let token: string;
  let lines: string[] = [];
  let spy: jest.SpyInstance;

  beforeAll(async () => {
    app = await bootApp(undefined, { ORCHESTRATOR_BASE_URL: await fake.start() });
    token = await login(app, 'alice');
  });
  afterAll(async () => {
    await app.close();
    await fake.stop();
  });
  beforeEach(() => {
    fake.reset({ kind: 'reply', status: 200, body: ORDER_BODY });
    lines = [];
    spy = jest.spyOn(process.stdout, 'write').mockImplementation((chunk: string | Uint8Array) => {
      lines.push(typeof chunk === 'string' ? chunk : Buffer.from(chunk).toString('utf8'));
      return true;
    });
  });
  afterEach(() => spy.mockRestore());

  const parsed = () =>
    lines
      .join('')
      .split('\n')
      .filter((l) => l.trim())
      .map((l) => JSON.parse(l) as Record<string, unknown>);

  it('GET /orders/{id}: upstream and request lines have the response correlationId and the orderId', async () => {
    fake.next({ kind: 'reset' }, { kind: 'reply', status: 200, body: ORDER_BODY });
    const res = await request(app.getHttpServer()).get(`/orders/${ORDER_ID}`).set('Authorization', `Bearer ${token}`);
    const cid = res.headers['x-correlation-id'];

    const mine = parsed().filter((l) => ['upstream_call', 'upstream_error'].includes(l.event as string) || l.message === 'request');
    expect(mine.map((l) => l.event ?? l.message)).toEqual(['upstream_error', 'upstream_call', 'request']);
    for (const l of mine) {
      expect(l.correlationId).toBe(cid);
      expect(l.orderId).toBe(ORDER_ID);
    }
    expect(JSON.stringify(mine)).not.toContain(token);
  });

  it('POST /orders: the request line carries the orderId from the created order', async () => {
    fake.next({ kind: 'reply', status: 201, body: ORDER_BODY });
    const res = await request(app.getHttpServer())
      .post('/orders')
      .set('Authorization', `Bearer ${token}`)
      .set('Idempotency-Key', 'log-test')
      .send({ items: [{ sku: 'SKU-A1', quantity: 1, unitPriceMinor: 100 }], currency: 'EGP' });
    expect(res.status).toBe(201);
    const reqLine = parsed().find((l) => l.message === 'request');
    expect(reqLine?.correlationId).toBe(res.headers['x-correlation-id']);
    expect(reqLine?.orderId).toBe(ORDER_ID);
    expect(reqLine?.status).toBe(201);
  });
});
