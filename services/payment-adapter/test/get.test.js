'use strict';

// GET /payments/{attemptId} never creates or changes anything (rule 11: the
// reconciler may call it any number of times). Proven by snapshotting every table
// before and after many GETs, for every kind of payment and for unknown ids.

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { startAdapter, newPool, call, paymentRequest, waitFor } = require('./helpers');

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

async function snapshot() {
  const tables = ['payments', 'charges', 'first_try_faults', 'scenario_overrides'];
  const out = {};
  for (const t of tables) {
    const r = await pool.query(`SELECT count(*)::int AS n, md5(coalesce(string_agg(x::text, '|' ORDER BY x::text), '')) AS h FROM payments.${t} x`);
    out[t] = r.rows[0];
  }
  return out;
}

describe('GET /payments/{attemptId}', () => {
  it('returns the contract shape', async () => {
    const req = paymentRequest();
    await call(adapter.url, 'POST', '/payments', { body: req });
    const g = await call(adapter.url, 'GET', `/payments/${req.attemptId}`);
    assert.equal(g.status, 200);
    assert.deepEqual(Object.keys(g.body).sort(), ['amountMinor', 'attemptId', 'currency', 'orderId', 'status', 'updatedAt']);
    assert.equal(g.body.amountMinor, req.amountMinor);
    assert.match(g.body.updatedAt, /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/);
  });

  it('never creates or changes a row: tables are identical before and after 40 GETs', async () => {
    const confirmed = paymentRequest();
    const failed = paymentRequest({ amountMinor: 125090 });
    const pending = paymentRequest();
    await call(adapter.url, 'PUT', `/admin/scenarios/${pending.orderId}`, { body: { scenario: 'DELAYED_SUCCESS', delayMs: 600000 } });
    for (const r of [confirmed, failed, pending]) await call(adapter.url, 'POST', '/payments', { body: r });
    const neverPosted = randomUUID();
    const faulty = paymentRequest({ amountMinor: 125095 }); // first try 500: only a marker row
    await call(adapter.url, 'POST', '/payments', { body: faulty });
    // nothing may become due while we compare (the worker would legitimately change it)
    await waitFor(
      async () => (await pool.query("SELECT 1 FROM payments.payments WHERE due_at <= now() + interval '30 seconds'")).rowCount === 0,
      10000,
      'no rows due in the next 30 s',
    );

    const before = await snapshot();
    const ids = [confirmed.attemptId, failed.attemptId, pending.attemptId, neverPosted, faulty.attemptId];
    const want = { [confirmed.attemptId]: 200, [failed.attemptId]: 200, [pending.attemptId]: 200, [neverPosted]: 404, [faulty.attemptId]: 404 };
    for (let i = 0; i < 8; i++) {
      for (const id of ids) assert.equal((await call(adapter.url, 'GET', `/payments/${id}`)).status, want[id]);
    }
    const after = await snapshot();
    assert.deepEqual(after, before);
    assert.equal((await call(adapter.url, 'GET', `/payments/${pending.attemptId}`)).body.status, 'PENDING');
  });

  it('an unknown or malformed attemptId is 404 with the error shape', async () => {
    for (const id of [randomUUID(), 'not-a-uuid']) {
      const g = await call(adapter.url, 'GET', `/payments/${id}`);
      assert.equal(g.status, 404);
      assert.deepEqual(Object.keys(g.body).sort(), ['correlationId', 'error', 'message']);
    }
  });
});
