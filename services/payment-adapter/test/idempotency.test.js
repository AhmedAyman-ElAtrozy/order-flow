'use strict';

// POST /payments is idempotent by attemptId, under concurrency, against the real
// Postgres: one payment and at most one charge, whatever happens.

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { startAdapter, newPool, call, paymentRequest, counts, waitFor } = require('./helpers');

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

describe('idempotency by attemptId', () => {
  it('20 concurrent identical POSTs create exactly one payment and one charge', async () => {
    const req = paymentRequest();
    const answers = await Promise.all(Array.from({ length: 20 }, () => call(adapter.url, 'POST', '/payments', { body: req })));
    for (const a of answers) {
      assert.equal(a.status, 200);
      assert.deepEqual(a.body, { attemptId: req.attemptId, status: 'CONFIRMED' });
    }
    assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
  });

  it('20 concurrent identical POSTs of a DELAYED_SUCCESS payment: one payment, one charge once it is due', async () => {
    const req = paymentRequest({ amountMinor: 125091 });
    const answers = await Promise.all(Array.from({ length: 20 }, () => call(adapter.url, 'POST', '/payments', { body: req })));
    assert.ok(answers.every((a) => a.status === 200 && a.body.status === 'PENDING'));
    await waitFor(async () => (await counts(pool, req.attemptId)).status === 'CONFIRMED', 5000, 'CONFIRMED');
    assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
  });

  it('the same attemptId with a different amount, or a different orderId, is 409 and changes nothing', async () => {
    const req = paymentRequest();
    assert.equal((await call(adapter.url, 'POST', '/payments', { body: req })).status, 200);
    const amount = await call(adapter.url, 'POST', '/payments', { body: { ...req, amountMinor: req.amountMinor + 1 } });
    assert.equal(amount.status, 409);
    assert.equal(amount.body.error, 'ATTEMPT_CONFLICT');
    assert.ok(amount.body.correlationId);
    const order = await call(adapter.url, 'POST', '/payments', { body: { ...req, orderId: randomUUID() } });
    assert.equal(order.status, 409);
    assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
    const row = await pool.query('SELECT amount_minor, order_id FROM payments.payments WHERE attempt_id = $1', [req.attemptId]);
    assert.equal(Number(row.rows[0].amount_minor), req.amountMinor);
    assert.equal(row.rows[0].order_id, req.orderId);
  });

  it('concurrent POSTs mixing two amounts for one attemptId: one payment; the loser gets 409', async () => {
    const req = paymentRequest();
    const answers = await Promise.all(
      Array.from({ length: 20 }, (_, i) => call(adapter.url, 'POST', '/payments', { body: { ...req, amountMinor: req.amountMinor + (i % 2) } })),
    );
    const ok = answers.filter((a) => a.status === 200).length;
    const conflict = answers.filter((a) => a.status === 409).length;
    assert.equal(ok + conflict, 20);
    assert.ok(ok >= 1 && conflict >= 1, `ok=${ok} conflict=${conflict}`);
    assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
  });

  it('repeating after CONFIRMED returns CONFIRMED and writes no new charge row', async () => {
    const req = paymentRequest();
    await call(adapter.url, 'POST', '/payments', { body: req });
    const before = await pool.query('SELECT charged_at FROM payments.charges WHERE attempt_id = $1', [req.attemptId]);
    for (let i = 0; i < 3; i++) {
      const r = await call(adapter.url, 'POST', '/payments', { body: req });
      assert.deepEqual(r.body, { attemptId: req.attemptId, status: 'CONFIRMED' });
    }
    const after = await pool.query('SELECT charged_at FROM payments.charges WHERE attempt_id = $1', [req.attemptId]);
    assert.equal(after.rowCount, 1);
    assert.deepEqual(after.rows, before.rows);
  });

  it('a different callbackUrl for the same attemptId is not a conflict (not a money field) and is ignored', async () => {
    const req = paymentRequest();
    await call(adapter.url, 'POST', '/payments', { body: req });
    const r = await call(adapter.url, 'POST', '/payments', { body: { ...req, callbackUrl: 'http://127.0.0.1:9/other-callback' } });
    assert.equal(r.status, 200);
    const row = await pool.query('SELECT callback_url FROM payments.payments WHERE attempt_id = $1', [req.attemptId]);
    assert.equal(row.rows[0].callback_url, req.callbackUrl);
  });
});
