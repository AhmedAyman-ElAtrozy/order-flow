'use strict';

// Real processes, real Postgres:
//  - an idle pooled connection killed by the server must not crash the adapter
//    (the Week 3 Gate #2 gateway bug, as a regression test for this service);
//  - the delayed-outcome timer is durable: a PENDING payment whose adapter was killed
//    is completed by the next adapter process;
//  - the logs carry no token, no callback URL and no body.

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { spawnAdapter, newPool, call, paymentRequest, counts, waitFor, sleep, TOKEN } = require('./helpers');

let pool;
before(() => {
  pool = newPool();
});
after(async () => {
  await pool.end();
});

function stopChild(child) {
  return new Promise((resolve) => {
    if (child.exitCode !== null || child.signalCode !== null) return resolve();
    child.once('exit', () => resolve());
    child.kill('SIGKILL');
  });
}

describe('database connection loss', () => {
  it('terminating every idle connection of the adapter does not crash it; the next request works', async () => {
    const appName = `payment-adapter-it-${randomUUID().slice(0, 8)}`;
    const { child, out, url } = await spawnAdapter({ PAYMENTS_DB_APPLICATION_NAME: appName });
    try {
      // a few requests so the pool holds idle connections
      await Promise.all(Array.from({ length: 4 }, () => call(url, 'POST', '/payments', { body: paymentRequest() })));
      const idle = await pool.query("SELECT pid FROM pg_stat_activity WHERE application_name = $1 AND state = 'idle'", [appName]);
      assert.ok(idle.rowCount >= 1, 'the adapter holds at least one idle connection');
      const killed = await pool.query('SELECT count(*) FILTER (WHERE pg_terminate_backend(pid))::int AS n FROM pg_stat_activity WHERE application_name = $1', [appName]);
      assert.ok(killed.rows[0].n >= 1);
      await sleep(1000);
      assert.equal(child.exitCode, null, `the adapter must still run; output:\n${out.text}`);
      assert.match(out.text, /db_idle_client_error/);
      const req = paymentRequest();
      const r = await call(url, 'POST', '/payments', { body: req });
      assert.equal(r.status, 200);
      assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
    } finally {
      await stopChild(child);
    }
  });
});

describe('durable delayed outcomes', () => {
  it('a PENDING payment survives an adapter kill and is completed by the next process', async () => {
    const a = await spawnAdapter();
    const req = paymentRequest();
    try {
      await call(a.url, 'PUT', `/admin/scenarios/${req.orderId}`, { body: { scenario: 'DELAYED_SUCCESS', delayMs: 1500 } });
      const r = await call(a.url, 'POST', '/payments', { body: req });
      assert.equal(r.body.status, 'PENDING');
    } finally {
      await stopChild(a.child); // killed before the outcome is due
    }
    await sleep(2500); // now overdue, and no adapter is running
    assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 0, status: 'PENDING' });
    const b = await spawnAdapter();
    try {
      await waitFor(async () => (await counts(pool, req.attemptId)).status === 'CONFIRMED', 5000, 'CONFIRMED after restart');
      assert.deepEqual(await counts(pool, req.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
      assert.match(b.out.text, /delayed_outcome_applied/);
    } finally {
      await stopChild(b.child);
    }
  });

  it('two adapters running at once apply each due outcome exactly once (SKIP LOCKED)', async () => {
    const a = await spawnAdapter();
    const b = await spawnAdapter();
    const reqs = Array.from({ length: 10 }, () => paymentRequest({ amountMinor: 125091 }));
    try {
      await Promise.all(reqs.map((r, i) => call(i % 2 ? a.url : b.url, 'POST', '/payments', { body: r })));
      for (const r of reqs) {
        await waitFor(async () => (await counts(pool, r.attemptId)).status === 'CONFIRMED', 6000, 'CONFIRMED');
        assert.deepEqual(await counts(pool, r.attemptId), { payments: 1, charges: 1, status: 'CONFIRMED' });
      }
    } finally {
      await stopChild(a.child);
      await stopChild(b.child);
    }
  });
});

describe('logs', () => {
  it('never contain the service token, the callback URL or a request body', async () => {
    const { child, out, url } = await spawnAdapter({ LOG_LEVEL: 'debug' });
    const marker = `http://127.0.0.1:9/secret-callback-${randomUUID()}`;
    try {
      const req = paymentRequest({ callbackUrl: marker });
      await call(url, 'POST', '/payments', { body: req });
      await call(url, 'POST', '/payments', { body: { ...req, amountMinor: 1 } }); // 409
      await call(url, 'POST', '/payments', { body: { ...req, attemptId: 'x' } }); // 400
      await call(url, 'GET', `/payments/${req.attemptId}`, { token: 'wrong-token-wrong-token' }); // 401
      await sleep(300);
    } finally {
      await stopChild(child);
    }
    assert.ok(out.text.length > 0);
    assert.ok(!out.text.includes(TOKEN), 'service token must not be logged');
    assert.ok(!out.text.includes('wrong-token-wrong-token'), 'a sent token must not be logged');
    assert.ok(!out.text.includes(marker), 'the callback URL (part of the body) must not be logged');
    assert.ok(!/"callbackUrl"|"amountMinor"/.test(out.text), 'no body fields in logs');
    // every request line about a payment carries both ids
    const lines = out.text.split('\n').filter((l) => l.includes('"event":"http_request"') && l.includes('"path":"/payments"'));
    assert.ok(lines.length >= 2);
    for (const l of lines.filter((x) => x.includes('"status":200'))) {
      assert.match(l, /"correlationId":"[0-9a-f-]{36}"/);
      assert.match(l, /"orderId":"[0-9a-f-]{36}"/);
    }
  });
});
