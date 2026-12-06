'use strict';

// X-Service-Token on every route (the test API included), the test API's flag, and
// strict request validation.

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { startAdapter, call, paymentRequest, TOKEN } = require('./helpers');

let on; // PAYMENT_ENABLE_TEST_API=true
let off; // flag off (the default)

before(async () => {
  on = await startAdapter({ PAYMENT_ENABLE_TEST_API: 'true' });
  off = await startAdapter({ PAYMENT_ENABLE_TEST_API: '' }); // unset: default false
});
after(async () => {
  await on.stop();
  await off.stop();
});

const ROUTES = [
  ['POST', '/payments', paymentRequest()],
  ['GET', `/payments/${randomUUID()}`, undefined],
  ['PUT', `/admin/scenarios/${randomUUID()}`, { scenario: 'FAIL' }],
  ['DELETE', `/admin/scenarios/${randomUUID()}`, undefined],
  ['GET', '/no/such/route', undefined],
];

function assertErrorShape(r, status, error) {
  assert.equal(r.status, status);
  assert.deepEqual(Object.keys(r.body).sort(), ['correlationId', 'error', 'message']);
  assert.equal(r.body.error, error);
  assert.equal(r.headers.get('x-correlation-id'), r.body.correlationId);
}

describe('service token', () => {
  for (const [instance, name] of [[() => on, 'test API on'], [() => off, 'test API off']]) {
    for (const [method, p, body] of ROUTES) {
      it(`${name}: ${method} ${p.replace(/[0-9a-f-]{36}/, '{id}')} is 401 without a token, with a wrong one, and with a prefix of the right one`, async () => {
        for (const token of [null, 'wrong-token-wrong-token', TOKEN.slice(0, -1), TOKEN + 'x', '']) {
          const r = await call(instance().url, method, p, { body, token });
          assertErrorShape(r, 401, 'UNAUTHENTICATED');
        }
      });
    }
  }

  it('the X-Correlation-Id sent is echoed; a malformed one is replaced', async () => {
    const id = randomUUID();
    const r = await call(on.url, 'GET', `/payments/${randomUUID()}`, { headers: { 'X-Correlation-Id': id } });
    assert.equal(r.body.correlationId, id);
    const bad = await call(on.url, 'GET', `/payments/${randomUUID()}`, { headers: { 'X-Correlation-Id': 'not-a-uuid' } });
    assert.notEqual(bad.body.correlationId, 'not-a-uuid');
    assert.match(bad.body.correlationId, /^[0-9a-f-]{36}$/);
  });
});

describe('test API flag', () => {
  it('is off by default: PUT and DELETE /admin/scenarios are 404 with a valid token', async () => {
    const orderId = randomUUID();
    assertErrorShape(await call(off.url, 'PUT', `/admin/scenarios/${orderId}`, { body: { scenario: 'FAIL' } }), 404, 'NOT_FOUND');
    assertErrorShape(await call(off.url, 'DELETE', `/admin/scenarios/${orderId}`), 404, 'NOT_FOUND');
  });

  it('with the flag off, an override left in the table from a test run is ignored', async () => {
    const req = paymentRequest({ amountMinor: 125000 });
    await call(on.url, 'PUT', `/admin/scenarios/${req.orderId}`, { body: { scenario: 'FAIL' } });
    const r = await call(off.url, 'POST', '/payments', { body: req });
    assert.equal(r.body.status, 'CONFIRMED');
  });

  it('with the flag on, the API validates its body', async () => {
    const id = randomUUID();
    assert.equal((await call(on.url, 'PUT', `/admin/scenarios/${id}`, { body: { scenario: 'NOPE' } })).status, 400);
    assert.equal((await call(on.url, 'PUT', `/admin/scenarios/${id}`, { body: { scenario: 'FAIL', delayMs: -1 } })).status, 400);
    assert.equal((await call(on.url, 'PUT', `/admin/scenarios/${id}`, { body: { scenario: 'FAIL', extra: 1 } })).status, 400);
    assert.equal((await call(on.url, 'PUT', `/admin/scenarios/${id}`, { body: { scenario: 'FAIL', delayMs: 10 } })).status, 200);
  });
});

describe('POST /payments validation (400, nothing created)', () => {
  const base = paymentRequest();
  const cases = {
    'not an object': '[1,2]',
    'malformed JSON': '{"attemptId":',
    'unknown field': { ...base, extra: 1 },
    'missing callbackUrl': { attemptId: base.attemptId, orderId: base.orderId, amountMinor: 1, currency: 'EGP' },
    'attemptId not a UUID': { ...base, attemptId: 'abc' },
    'orderId not a UUID': { ...base, orderId: 'abc' },
    'amount zero': { ...base, amountMinor: 0 },
    'amount negative': { ...base, amountMinor: -5 },
    'amount fractional': { ...base, amountMinor: 1.5 },
    'amount as string': { ...base, amountMinor: '100' },
    'amount above 2^53-1': { ...base, amountMinor: 2 ** 53 },
    'currency USD': { ...base, currency: 'USD' },
    'callbackUrl ftp': { ...base, callbackUrl: 'ftp://x/y' },
    'callbackUrl not a URL': { ...base, callbackUrl: 'nope' },
  };
  for (const [name, body] of Object.entries(cases)) {
    it(name, async () => {
      const r = await call(on.url, 'POST', '/payments', { body });
      assertErrorShape(r, 400, 'VALIDATION_FAILED');
    });
  }
  it('a body over 64 KiB is 400', async () => {
    const r = await call(on.url, 'POST', '/payments', { body: { ...base, pad: 'x'.repeat(70000) } });
    assertErrorShape(r, 400, 'VALIDATION_FAILED');
  });
});

// Task 25 (attack D4): the adapter connects to callbackUrl and hands it a correctly signed
// callback, so only configured origins are accepted (the tests allow http://127.0.0.1:*).
describe('POST /payments callbackUrl must be on an allowed origin (400, nothing created)', () => {
  const urls = {
    'another host': 'http://evil.example:9/hook',
    'cloud metadata address': 'http://169.254.169.254/latest/meta-data',
    'allowed host, other scheme': 'https://127.0.0.1:9/internal/payment-callbacks',
    'allowed host with user:password': 'http://user:pw@127.0.0.1:9/internal/payment-callbacks',
    'localhost spelled differently': 'http://localhost:9/internal/payment-callbacks',
    'allowed host as a subdomain prefix': 'http://127.0.0.1.evil.example:9/x',
  };
  for (const [name, callbackUrl] of Object.entries(urls)) {
    it(name, async () => {
      const req = paymentRequest({ callbackUrl });
      const r = await call(on.url, 'POST', '/payments', { body: req });
      assertErrorShape(r, 400, 'VALIDATION_FAILED');
      assert.match(r.body.message, /origin is not allowed|http\(s\) URL/);
      const g = await call(on.url, 'GET', `/payments/${req.attemptId}`);
      assert.equal(g.status, 404, 'nothing was created');
    });
  }
  it('an allowed origin is accepted', async () => {
    const r = await call(on.url, 'POST', '/payments', { body: paymentRequest() });
    assert.equal(r.status, 200);
  });
  it('a malformed or empty allowlist fails startup', () => {
    const { parseOrigins } = require('../src/config');
    for (const bad of ['', '*', 'http://a', 'http://a:8080/path', 'ftp://a:21', 'http://a:8080, nope']) {
      assert.throws(() => parseOrigins(bad), /PAYMENT_CALLBACK_ALLOWED_ORIGINS/, bad);
    }
    assert.deepEqual(parseOrigins('http://Order-Orchestrator:8080, http://127.0.0.1:*'), [
      { protocol: 'http:', hostname: 'order-orchestrator', port: '8080' },
      { protocol: 'http:', hostname: '127.0.0.1', port: '*' },
    ]);
  });
});
