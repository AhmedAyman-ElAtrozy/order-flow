'use strict';

// Every scenario, reproduced twice: once by the amount rule (last two digits of
// amountMinor) and once by the override API (with an amount that would say SUCCESS).
// Real HTTP, real Postgres.

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { startAdapter, newPool, call, paymentRequest, counts, waitFor } = require('./helpers');

const CLIENT_TIMEOUT_MS = 3000; // the Orchestrator's client timeout (rule 11)

let adapter;
let pool;

before(async () => {
  adapter = await startAdapter();
  pool = newPool();
});
after(async () => {
  await adapter.stop();
  await pool.end();
});

// prepare returns a payment request that will run `scenario`, chosen by `how`.
async function prepare(scenario, how) {
  const AMOUNT = { SUCCESS: 125000, FAIL: 125090, DELAYED_SUCCESS: 125091, DELAYED_FAIL: 125092, TIMEOUT_CHARGED: 125093, TIMEOUT_NOT_CHARGED: 125094, ERROR_THEN_SUCCESS: 125095 };
  if (how === 'amount') return paymentRequest({ amountMinor: AMOUNT[scenario] });
  const req = paymentRequest({ amountMinor: 125000 }); // amount rule alone would say SUCCESS
  const r = await call(adapter.url, 'PUT', `/admin/scenarios/${req.orderId}`, { body: { scenario } });
  assert.equal(r.status, 200);
  assert.deepEqual(r.body, { orderId: req.orderId, scenario, delayMs: null });
  return req;
}

// postWithClientTimeout behaves like the Orchestrator: it gives up after 3 s.
async function postWithClientTimeout(req) {
  const started = Date.now();
  try {
    const r = await call(adapter.url, 'POST', '/payments', { body: req, signal: AbortSignal.timeout(CLIENT_TIMEOUT_MS) });
    return { timedOut: false, ms: Date.now() - started, ...r };
  } catch (err) {
    if (err.name === 'TimeoutError' || err.name === 'AbortError') return { timedOut: true, ms: Date.now() - started };
    throw err;
  }
}

for (const how of ['amount', 'override']) {
  describe(`scenarios chosen by ${how}`, () => {
    it('SUCCESS: CONFIRMED and one charge, in one answer', async () => {
      const req = await prepare('SUCCESS', how);
      const r = await call(adapter.url, 'POST', '/payments', { body: req });
      assert.equal(r.status, 200);
      assert.deepEqual(r.body, { attemptId: req.attemptId, status: 'CONFIRMED' });
      assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
    });

    it('FAIL: FAILED, no charge', async () => {
      const req = await prepare('FAIL', how);
      const r = await call(adapter.url, 'POST', '/payments', { body: req });
      assert.equal(r.status, 200);
      assert.deepEqual(r.body, { attemptId: req.attemptId, status: 'FAILED' });
      assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 0, status: 'FAILED' });
    });

    it('DELAYED_SUCCESS: PENDING, then CONFIRMED with one charge (visible through GET)', async () => {
      const req = await prepare('DELAYED_SUCCESS', how);
      const r = await call(adapter.url, 'POST', '/payments', { body: req });
      assert.deepEqual(r.body, { attemptId: req.attemptId, status: 'PENDING' });
      assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 0, status: 'PENDING' });
      const g = await waitFor(async () => {
        const x = await call(adapter.url, 'GET', `/payments/${req.attemptId}`);
        return x.body.status === 'CONFIRMED' ? x : null;
      }, 5000, 'CONFIRMED');
      assert.equal(g.body.orderId, req.orderId);
      assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
    });

    it('DELAYED_FAIL: PENDING, then FAILED with no charge', async () => {
      const req = await prepare('DELAYED_FAIL', how);
      const r = await call(adapter.url, 'POST', '/payments', { body: req });
      assert.deepEqual(r.body, { attemptId: req.attemptId, status: 'PENDING' });
      await waitFor(async () => (await call(adapter.url, 'GET', `/payments/${req.attemptId}`)).body.status === 'FAILED', 5000, 'FAILED');
      assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 0, status: 'FAILED' });
    });

    it('TIMEOUT_CHARGED: the 3 s client gives up, but the payment is CONFIRMED and charged once', async () => {
      const req = await prepare('TIMEOUT_CHARGED', how);
      const r = await postWithClientTimeout(req);
      assert.equal(r.timedOut, true, 'the response must take longer than the 3 s client timeout');
      // money moved, response lost
      assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
      const again = await call(adapter.url, 'POST', '/payments', { body: req });
      assert.deepEqual(again.body, { attemptId: req.attemptId, status: 'CONFIRMED' });
      assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
    });

    it('TIMEOUT_NOT_CHARGED: the first try hangs past 3 s and creates nothing; a re-POST starts fresh', async () => {
      const req = await prepare('TIMEOUT_NOT_CHARGED', how);
      const r = await postWithClientTimeout(req);
      assert.equal(r.timedOut, true);
      await new Promise((res) => setTimeout(res, 800)); // let the held request finish on the server
      assert.equal((await call(adapter.url, 'GET', `/payments/${req.attemptId}`)).status, 404);
      assert.deepEqual(await counts(pool, req.attemptId), { payments: 0, charges: 0, status: null });
      const again = await call(adapter.url, 'POST', '/payments', { body: req });
      assert.deepEqual(again.body, { attemptId: req.attemptId, status: 'CONFIRMED' });
      assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
    });

    it('ERROR_THEN_SUCCESS: the first POST is 500 and creates nothing; the next succeeds', async () => {
      const req = await prepare('ERROR_THEN_SUCCESS', how);
      const first = await call(adapter.url, 'POST', '/payments', { body: req });
      assert.equal(first.status, 500);
      assert.equal(first.body.error, 'INTERNAL');
      assert.equal((await call(adapter.url, 'GET', `/payments/${req.attemptId}`)).status, 404);
      const second = await call(adapter.url, 'POST', '/payments', { body: req });
      assert.deepEqual(second.body, { attemptId: req.attemptId, status: 'CONFIRMED' });
      assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
    });
  });
}

describe('TIMEOUT_FAILED (override only)', () => {
  it('the payment is FAILED with no charge, but the answer is held past the 3 s client timeout', async () => {
    const req = await prepare('TIMEOUT_FAILED', 'override');
    const r = await postWithClientTimeout(req);
    assert.equal(r.timedOut, true);
    assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 0, status: 'FAILED' });
    const g = await call(adapter.url, 'GET', `/payments/${req.attemptId}`);
    assert.equal(g.body.status, 'FAILED');
  });
});

describe('scenario precedence', () => {
  it('amounts ending 00-89 are SUCCESS; 96-99 use PAYMENT_DEFAULT_SCENARIO', async () => {
    const other = await startAdapter({ PAYMENT_DEFAULT_SCENARIO: 'FAIL' });
    try {
      for (const [amount, want] of [[100, 'CONFIRMED'], [189, 'CONFIRMED'], [196, 'FAILED'], [199, 'FAILED']]) {
        const req = paymentRequest({ amountMinor: amount });
        const r = await call(other.url, 'POST', '/payments', { body: req });
        assert.equal(r.body.status, want, `amount ${amount}`);
      }
    } finally {
      await other.stop();
    }
  });

  it('an override wins over the amount rule, and its delayMs is used', async () => {
    const req = paymentRequest({ amountMinor: 125090 }); // amount says FAIL
    await call(adapter.url, 'PUT', `/admin/scenarios/${req.orderId}`, { body: { scenario: 'DELAYED_SUCCESS', delayMs: 1500 } });
    const started = Date.now();
    const r = await call(adapter.url, 'POST', '/payments', { body: req });
    assert.equal(r.body.status, 'PENDING');
    await waitFor(async () => (await counts(pool, req.attemptId)).status === 'CONFIRMED', 6000, 'CONFIRMED');
    assert.ok(Date.now() - started >= 1400, 'the override delay (1500 ms) is used');
    const d = await call(adapter.url, 'DELETE', `/admin/scenarios/${req.orderId}`);
    assert.equal(d.status, 204);
  });

  it('only a NEW attemptId runs a scenario: changing the override later does not change an existing payment', async () => {
    const req = await prepare('SUCCESS', 'override');
    await call(adapter.url, 'POST', '/payments', { body: req });
    await call(adapter.url, 'PUT', `/admin/scenarios/${req.orderId}`, { body: { scenario: 'FAIL' } });
    const again = await call(adapter.url, 'POST', '/payments', { body: req });
    assert.equal(again.body.status, 'CONFIRMED');
    assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
  });
});
