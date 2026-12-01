import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { FakeOrchestrator, ORDER_ID } from './fake-orchestrator';
import { bootApp, login } from './helpers';

// The Orchestrator does not implement the admin routes yet, so these run
// against a fake upstream only.
describe('admin: role-checked forwards', () => {
  const fake = new FakeOrchestrator();
  let app: INestApplication;
  const tokens: Record<string, string> = {};
  const http = () => request(app.getHttpServer());

  beforeAll(async () => {
    app = await bootApp(undefined, { ORCHESTRATOR_BASE_URL: await fake.start() });
    for (const u of ['alice', 'sam', 'olga']) tokens[u] = await login(app, u);
  });
  afterAll(async () => {
    await app.close();
    await fake.stop();
  });
  beforeEach(() => fake.reset({ kind: 'reply', status: 200, body: { items: [] } }));

  describe('GET /admin/exceptions', () => {
    it.each(['sam', 'olga'])('forwards for %s with the limit', async (user) => {
      const res = await http().get('/admin/exceptions?limit=10').set('Authorization', `Bearer ${tokens[user]}`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual({ items: [] });
      expect(fake.seen[0].url).toBe('/admin/exceptions?limit=10');
      expect(fake.seen[0].headers.authorization).toBe(`Bearer ${tokens[user]}`);
    });

    it('omits limit when not given', async () => {
      await http().get('/admin/exceptions').set('Authorization', `Bearer ${tokens.sam}`);
      expect(fake.seen[0].url).toBe('/admin/exceptions');
    });

    it('returns 403 for a customer', async () => {
      const res = await http().get('/admin/exceptions').set('Authorization', `Bearer ${tokens.alice}`);
      expect(res.status).toBe(403);
      expect(fake.seen).toHaveLength(0);
    });

    it.each(['0', '101', 'abc', '1.5'])('returns 400 for limit=%s', async (limit) => {
      const res = await http().get(`/admin/exceptions?limit=${limit}`).set('Authorization', `Bearer ${tokens.sam}`);
      expect(res.status).toBe(400);
      expect(res.body.error).toBe('VALIDATION_FAILED');
      expect(fake.seen).toHaveLength(0);
    });

    it('returns 400 for an unknown query parameter', async () => {
      const res = await http().get('/admin/exceptions?status=X').set('Authorization', `Bearer ${tokens.sam}`);
      expect(res.status).toBe(400);
    });
  });

  describe('POST /admin/orders/{id}/reconcile', () => {
    it('forwards for ops_admin', async () => {
      const body = { orderId: ORDER_ID, status: 'CONFIRMED', paymentStatus: 'CONFIRMED' };
      fake.next({ kind: 'reply', status: 200, body });
      const res = await http().post(`/admin/orders/${ORDER_ID}/reconcile`).set('Authorization', `Bearer ${tokens.olga}`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual(body);
      expect(fake.seen[0].method).toBe('POST');
      expect(fake.seen[0].url).toBe(`/admin/orders/${ORDER_ID}/reconcile`);
    });

    it.each(['alice', 'sam'])('returns 403 for %s', async (user) => {
      const res = await http().post(`/admin/orders/${ORDER_ID}/reconcile`).set('Authorization', `Bearer ${tokens[user]}`);
      expect(res.status).toBe(403);
      expect(fake.seen).toHaveLength(0);
    });

    it('NEVER retries reconcile after a reset', async () => {
      fake.next({ kind: 'reset' }, { kind: 'reply', status: 200, body: {} });
      const res = await http().post(`/admin/orders/${ORDER_ID}/reconcile`).set('Authorization', `Bearer ${tokens.olga}`);
      expect(res.status).toBe(503);
      expect(fake.seen).toHaveLength(1);
    });

    it('retries GET /admin/exceptions once after a reset', async () => {
      fake.next({ kind: 'reset' }, { kind: 'reply', status: 200, body: { items: [] } });
      const res = await http().get('/admin/exceptions').set('Authorization', `Bearer ${tokens.olga}`);
      expect(res.status).toBe(200);
      expect(fake.seen).toHaveLength(2);
    });
  });
});
