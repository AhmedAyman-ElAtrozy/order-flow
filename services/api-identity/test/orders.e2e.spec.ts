import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { FakeOrchestrator, ORDER_BODY, ORDER_ID } from './fake-orchestrator';
import { bootApp, login, UUID_RE } from './helpers';

const VALID = {
  items: [
    { sku: 'SKU-KEYBOARD-01', quantity: 2, unitPriceMinor: 125000 },
    { sku: 'SKU-MOUSE-02', quantity: 1, unitPriceMinor: 45000 },
  ],
  currency: 'EGP',
};

describe('orders: forwarding to the Orchestrator', () => {
  const fake = new FakeOrchestrator();
  let app: INestApplication;
  let alice: string;
  let sam: string;
  let olga: string;
  const http = () => request(app.getHttpServer());
  const create = (token: string, body: unknown = VALID, key: string | null = 'key-1') => {
    const r = http().post('/orders').set('Authorization', `Bearer ${token}`);
    return (key === null ? r : r.set('Idempotency-Key', key)).send(body as object);
  };

  beforeAll(async () => {
    const base = await fake.start();
    app = await bootApp(undefined, { ORCHESTRATOR_BASE_URL: base });
    [alice, sam, olga] = await Promise.all([login(app, 'alice'), login(app, 'sam'), login(app, 'olga')]);
  });
  afterAll(async () => {
    await app.close();
    await fake.stop();
  });
  beforeEach(() => fake.reset({ kind: 'reply', status: 200, body: ORDER_BODY }));

  describe('POST /orders', () => {
    it('forwards Authorization and Idempotency-Key unchanged, a fresh X-Correlation-Id, and relays 201 + Location + body bytes', async () => {
      const raw = JSON.stringify(ORDER_BODY);
      fake.next({ kind: 'reply', status: 201, raw, headers: { location: `/orders/${ORDER_ID}` } });

      const res = await create(alice).set('X-Correlation-Id', '11111111-1111-4111-8111-111111111111');

      expect(res.status).toBe(201);
      expect(res.headers.location).toBe(`/orders/${ORDER_ID}`);
      expect(res.text).toBe(raw);
      const cid = res.headers['x-correlation-id'];
      expect(cid).toMatch(UUID_RE);
      expect(cid).not.toBe('11111111-1111-4111-8111-111111111111');

      expect(fake.seen).toHaveLength(1);
      const up = fake.seen[0];
      expect(up.method).toBe('POST');
      expect(up.url).toBe('/orders');
      expect(up.headers.authorization).toBe(`Bearer ${alice}`);
      expect(up.headers['idempotency-key']).toBe('key-1');
      expect(up.headers['x-correlation-id']).toBe(cid);
      expect(JSON.parse(up.body)).toEqual(VALID);
    });

    it.each([
      ['duplicate SKU', { ...VALID, items: [VALID.items[0], { ...VALID.items[0], quantity: 3 }] }],
      ['unknown top-level field', { ...VALID, customerId: '3f1c9e2a-6b7d-4e58-a1c3-9d2e4f6b8a01' }],
      ['unknown item field', { ...VALID, items: [{ ...VALID.items[0], discount: 1 }] }],
      ['no items', { ...VALID, items: [] }],
      ['51 items', { ...VALID, items: Array.from({ length: 51 }, (_, i) => ({ sku: `SKU-${i}`, quantity: 1, unitPriceMinor: 1 })) }],
      ['quantity 0', { ...VALID, items: [{ ...VALID.items[0], quantity: 0 }] }],
      ['quantity 1001', { ...VALID, items: [{ ...VALID.items[0], quantity: 1001 }] }],
      ['quantity as string', { ...VALID, items: [{ ...VALID.items[0], quantity: '2' }] }],
      ['fractional price', { ...VALID, items: [{ ...VALID.items[0], unitPriceMinor: 1.5 }] }],
      ['lowercase sku', { ...VALID, items: [{ ...VALID.items[0], sku: 'sku-1' }] }],
      ['bad currency', { ...VALID, currency: 'egp' }],
      ['missing currency', { items: VALID.items }],
    ])('returns 400 VALIDATION_FAILED for %s without calling the Orchestrator', async (_n, body) => {
      const res = await create(alice, body);
      expect(res.status).toBe(400);
      expect(res.body.error).toBe('VALIDATION_FAILED');
      expect(Object.keys(res.body).sort()).toEqual(['correlationId', 'error', 'message']);
      expect(fake.seen).toHaveLength(0);
    });

    it('names the duplicate-SKU rule in the message', async () => {
      const res = await create(alice, { ...VALID, items: [VALID.items[0], VALID.items[0]] });
      expect(res.body.message).toContain('same sku');
    });

    it.each([
      ['missing', null],
      ['empty', ''],
      ['with a space', 'key 1'],
      ['with a slash', 'a/b'],
      ['129 chars', 'k'.repeat(129)],
    ])('returns 400 IDEMPOTENCY_KEY_MISSING for a key that is %s', async (_n, key) => {
      const res = await create(alice, VALID, key);
      expect(res.status).toBe(400);
      expect(res.body.error).toBe('IDEMPOTENCY_KEY_MISSING');
      expect(fake.seen).toHaveLength(0);
    });

    it('accepts a 128-char key', async () => {
      fake.next({ kind: 'reply', status: 201, body: ORDER_BODY });
      expect((await create(alice, VALID, 'k'.repeat(128))).status).toBe(201);
    });

    it('returns 403 for support and ops_admin without calling the Orchestrator', async () => {
      expect((await create(sam)).status).toBe(403);
      expect((await create(olga)).status).toBe(403);
      expect(fake.seen).toHaveLength(0);
    });

    it('passes a 409 IDEMPOTENCY_KEY_REUSED through, rebuilt as exactly { error, message, correlationId }', async () => {
      fake.next({
        kind: 'reply',
        status: 409,
        body: { error: 'IDEMPOTENCY_KEY_REUSED', message: 'key reused with a different payload', correlationId: 'x', debug: 'internal' },
      });
      const res = await create(alice);
      expect(res.status).toBe(409);
      expect(res.body).toEqual({
        error: 'IDEMPOTENCY_KEY_REUSED',
        message: 'key reused with a different payload',
        correlationId: res.headers['x-correlation-id'],
      });
    });
  });

  describe('GET /orders/{id} and /history', () => {
    it('relays 200 and the body', async () => {
      const res = await http().get(`/orders/${ORDER_ID}`).set('Authorization', `Bearer ${alice}`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual(ORDER_BODY);
      expect(fake.seen[0].url).toBe(`/orders/${ORDER_ID}`);
      expect(fake.seen[0].method).toBe('GET');
    });

    it('relays history', async () => {
      const history = { orderId: ORDER_ID, entries: [] };
      fake.next({ kind: 'reply', status: 200, body: history });
      const res = await http().get(`/orders/${ORDER_ID}/history`).set('Authorization', `Bearer ${sam}`);
      expect(res.status).toBe(200);
      expect(res.body).toEqual(history);
      expect(fake.seen[0].url).toBe(`/orders/${ORDER_ID}/history`);
    });

    it('passes the Orchestrator 404 through (another customer order looks missing)', async () => {
      fake.next({ kind: 'reply', status: 404, body: { error: 'NOT_FOUND', message: 'order not found', correlationId: 'x' } });
      const res = await http().get(`/orders/${ORDER_ID}`).set('Authorization', `Bearer ${alice}`);
      expect(res.status).toBe(404);
      expect(res.body).toEqual({ error: 'NOT_FOUND', message: 'order not found', correlationId: res.headers['x-correlation-id'] });
    });

    it('returns 404 for a non-UUID id without calling the Orchestrator', async () => {
      const res = await http().get('/orders/not-a-uuid').set('Authorization', `Bearer ${alice}`);
      expect(res.status).toBe(404);
      expect(fake.seen).toHaveLength(0);
    });

    it('returns 401 without a token and never calls the Orchestrator', async () => {
      expect((await http().get(`/orders/${ORDER_ID}`)).status).toBe(401);
      expect(fake.seen).toHaveLength(0);
    });
  });

  describe('POST /orders/{id}/cancel', () => {
    it('relays 200 with the cancelled order, byte for byte', async () => {
      const raw = JSON.stringify({ ...ORDER_BODY, status: 'CANCELLED', statusReason: 'CUSTOMER' });
      fake.next({ kind: 'reply', status: 200, raw });
      const res = await http().post(`/orders/${ORDER_ID}/cancel`).set('Authorization', `Bearer ${alice}`);
      expect(res.status).toBe(200);
      expect(res.text).toBe(raw);
      expect(fake.seen[0].method).toBe('POST');
      expect(fake.seen[0].url).toBe(`/orders/${ORDER_ID}/cancel`);
      expect(fake.seen[0].headers.authorization).toBe(`Bearer ${alice}`);
    });

    it('relays 202 for a deferred cancel (payment outcome unknown)', async () => {
      const raw = JSON.stringify({ orderId: ORDER_ID, status: 'PAYMENT_UNKNOWN', cancelRequested: true });
      fake.next({ kind: 'reply', status: 202, raw });
      const res = await http().post(`/orders/${ORDER_ID}/cancel`).set('Authorization', `Bearer ${alice}`);
      expect(res.status).toBe(202);
      expect(res.text).toBe(raw);
    });

    it('relays 409 INVALID_STATE as { error, message, correlationId }', async () => {
      fake.next({ kind: 'reply', status: 409, body: { error: 'INVALID_STATE', message: 'the order can no longer be cancelled', correlationId: 'x' } });
      const res = await http().post(`/orders/${ORDER_ID}/cancel`).set('Authorization', `Bearer ${alice}`);
      expect(res.status).toBe(409);
      expect(res.body).toEqual({ error: 'INVALID_STATE', message: 'the order can no longer be cancelled', correlationId: res.headers['x-correlation-id'] });
    });

    it('never exposes a 501 any more: an upstream 501 becomes 500 INTERNAL', async () => {
      fake.next({ kind: 'reply', status: 501, body: { error: 'NOT_IMPLEMENTED', message: 'x' } });
      const res = await http().post(`/orders/${ORDER_ID}/cancel`).set('Authorization', `Bearer ${alice}`);
      expect(res.status).toBe(500);
      expect(res.body.error).toBe('INTERNAL');
    });

    it('allows ops_admin, forbids support', async () => {
      fake.next({ kind: 'reply', status: 200, body: { ...ORDER_BODY, status: 'CANCELLED' } });
      expect((await http().post(`/orders/${ORDER_ID}/cancel`).set('Authorization', `Bearer ${olga}`)).status).toBe(200);
      expect((await http().post(`/orders/${ORDER_ID}/cancel`).set('Authorization', `Bearer ${sam}`)).status).toBe(403);
      expect(fake.seen).toHaveLength(1);
    });
  });

  describe('upstream failures', () => {
    it('maps an Orchestrator 500 to 500 INTERNAL without leaking its message', async () => {
      fake.next({ kind: 'reply', status: 500, body: { error: 'INTERNAL', message: 'pq: relation orders does not exist at store.go:42' } });
      const res = await http().get(`/orders/${ORDER_ID}`).set('Authorization', `Bearer ${alice}`);
      expect(res.status).toBe(500);
      expect(res.body).toEqual({ error: 'INTERNAL', message: 'internal error', correlationId: res.headers['x-correlation-id'] });
      expect(fake.seen).toHaveLength(1); // a response arrived: never retried
    });

    it('maps an Orchestrator 503 to 503 UPSTREAM_UNAVAILABLE with the generic message', async () => {
      fake.next({ kind: 'reply', status: 503, body: { error: 'UPSTREAM_UNAVAILABLE', message: 'db down: dial tcp 10.0.0.5' } });
      const res = await http().get(`/orders/${ORDER_ID}`).set('Authorization', `Bearer ${alice}`);
      expect(res.status).toBe(503);
      expect(res.body.error).toBe('UPSTREAM_UNAVAILABLE');
      expect(res.body.message).not.toContain('10.0.0.5');
    });

    it('maps a non-JSON 4xx to the default body for that status', async () => {
      fake.next({ kind: 'reply', status: 400, raw: '<html>bad</html>' });
      const res = await create(alice);
      expect(res.status).toBe(400);
      expect(res.body).toEqual({ error: 'VALIDATION_FAILED', message: 'invalid request', correlationId: res.headers['x-correlation-id'] });
    });

    it('maps a 4xx outside the public list (413) to 400', async () => {
      fake.next({ kind: 'reply', status: 413, body: { error: 'TOO_LARGE', message: 'x' } });
      const res = await create(alice);
      expect(res.status).toBe(400);
      expect(res.body.error).toBe('VALIDATION_FAILED');
    });

    it('times out after 3 s with 503 and does not retry a timeout', async () => {
      fake.next({ kind: 'hang', ms: 6000 });
      const t0 = Date.now();
      const res = await http().get(`/orders/${ORDER_ID}`).set('Authorization', `Bearer ${alice}`);
      const elapsed = Date.now() - t0;
      expect(res.status).toBe(503);
      expect(res.body).toEqual({
        error: 'UPSTREAM_UNAVAILABLE',
        message: 'a dependency is unavailable, retry later',
        correlationId: res.headers['x-correlation-id'],
      });
      expect(elapsed).toBeGreaterThanOrEqual(2900);
      expect(elapsed).toBeLessThan(4000);
      expect(fake.seen).toHaveLength(1);
    });

    it('retries GET once after a connection reset before any response', async () => {
      fake.next({ kind: 'reset' }, { kind: 'reply', status: 200, body: ORDER_BODY });
      const res = await http().get(`/orders/${ORDER_ID}`).set('Authorization', `Bearer ${alice}`);
      expect(res.status).toBe(200);
      expect(fake.seen).toHaveLength(2);
    });

    it('retries POST /orders once after a reset, with the SAME Idempotency-Key', async () => {
      fake.next({ kind: 'reset' }, { kind: 'reply', status: 201, body: ORDER_BODY });
      const res = await create(alice, VALID, 'retry-key');
      expect(res.status).toBe(201);
      expect(fake.seen.map((s) => s.headers['idempotency-key'])).toEqual(['retry-key', 'retry-key']);
      expect(fake.seen[0].headers['x-correlation-id']).toBe(fake.seen[1].headers['x-correlation-id']);
    });

    it('retries at most once: two resets give 503', async () => {
      fake.next({ kind: 'reset' }, { kind: 'reset' }, { kind: 'reply', status: 200, body: ORDER_BODY });
      const res = await http().get(`/orders/${ORDER_ID}`).set('Authorization', `Bearer ${alice}`);
      expect(res.status).toBe(503);
      expect(fake.seen).toHaveLength(2);
    });

    it('NEVER retries cancel: one reset gives 503 and one upstream call', async () => {
      fake.next({ kind: 'reset' }, { kind: 'reply', status: 200, body: ORDER_BODY });
      const res = await http().post(`/orders/${ORDER_ID}/cancel`).set('Authorization', `Bearer ${alice}`);
      expect(res.status).toBe(503);
      expect(fake.seen).toHaveLength(1);
    });
  });
});

describe('orders: Orchestrator not reachable', () => {
  let app: INestApplication;
  beforeAll(async () => {
    // Port 9 (discard) is closed on loopback: connection refused.
    app = await bootApp(undefined, { ORCHESTRATOR_BASE_URL: 'http://127.0.0.1:9' });
  });
  afterAll(async () => {
    await app.close();
  });

  it('turns connection refused into 503 UPSTREAM_UNAVAILABLE', async () => {
    const token = await login(app, 'alice');
    const res = await request(app.getHttpServer()).get(`/orders/${ORDER_ID}`).set('Authorization', `Bearer ${token}`);
    expect(res.status).toBe(503);
    expect(res.body.error).toBe('UPSTREAM_UNAVAILABLE');
  });
});
