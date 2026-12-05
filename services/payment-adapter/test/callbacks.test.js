'use strict';

// Signed callbacks (Task 21), adapter side, against real Postgres and a real HTTP
// receiver that verifies exactly like the Orchestrator: decimal-seconds timestamp
// within 5 minutes, HMAC-SHA256(secret, ts + "." + RAW body) compared in constant time.

const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const http = require('node:http');
const { createHmac, timingSafeEqual } = require('node:crypto');
const { startAdapter, spawnAdapter, newPool, call, paymentRequest, waitFor, sleep, CALLBACK_SECRET } = require('./helpers');

// startReceiver: answers[i] is the status for the i-th request (then 200 forever).
function startReceiver(answers = []) {
  const got = [];
  const server = http.createServer((req, res) => {
    const chunks = [];
    req.on('data', (c) => chunks.push(c));
    req.on('end', () => {
      const raw = Buffer.concat(chunks);
      const ts = req.headers['x-of-timestamp'] || '';
      const sig = req.headers['x-of-signature'] || '';
      const fresh = /^\d+$/.test(ts) && Math.abs(Date.now() / 1000 - Number(ts)) <= 300;
      const want = createHmac('sha256', CALLBACK_SECRET).update(`${ts}.`).update(raw).digest();
      const sent = Buffer.from(sig, 'hex');
      const valid = fresh && sent.length === want.length && timingSafeEqual(sent, want);
      const entry = { at: Date.now(), ts, sig, raw: raw.toString('utf8'), correlationId: req.headers['x-correlation-id'], valid, fresh };
      got.push(entry);
      const scripted = answers[got.length - 1];
      const status = !valid ? 401 : scripted ?? 200;
      entry.status = status;
      res.writeHead(status, { 'Content-Type': 'application/json' });
      res.end('{}');
    });
  });
  return new Promise((resolve) => {
    server.listen(0, '127.0.0.1', () => resolve({ url: `http://127.0.0.1:${server.address().port}/internal/payment-callbacks`, got, server }));
  });
}

let pool;
before(() => {
  pool = newPool();
});
after(async () => {
  await pool.end();
});

async function callbacksOf(attemptId) {
  const r = await pool.query('SELECT * FROM payments.callbacks WHERE attempt_id = $1', [attemptId]);
  return r.rows;
}

describe('callback rows', () => {
  it('a PENDING payment that becomes final gets exactly one callback row, in the contract shape, in the same transaction', async () => {
    const recv = await startReceiver();
    const adapter = await startAdapter({ PAYMENT_CALLBACK_DISPATCH_ENABLED: 'false' });
    try {
      const req = paymentRequest({ amountMinor: 125091, callbackUrl: recv.url }); // DELAYED_SUCCESS
      const r = await call(adapter.url, 'POST', '/payments', { body: req });
      assert.equal(r.body.status, 'PENDING');
      assert.deepEqual(await callbacksOf(req.attemptId), [], 'no callback while PENDING');
      await waitFor(async () => (await callbacksOf(req.attemptId)).length === 1, 5000, 'callback row');
      const [cb] = await callbacksOf(req.attemptId);
      const p = (await pool.query('SELECT status, updated_at FROM payments.payments WHERE attempt_id = $1', [req.attemptId])).rows[0];
      assert.equal(p.status, 'CONFIRMED');
      assert.equal(cb.status, 'PENDING');
      assert.equal(cb.tries, 0);
      assert.equal(cb.callback_url, recv.url);
      assert.deepEqual(Object.keys(JSON.parse(cb.body)), ['providerEventId', 'attemptId', 'orderId', 'status', 'occurredAt']);
      assert.deepEqual(JSON.parse(cb.body), {
        providerEventId: cb.provider_event_id,
        attemptId: req.attemptId,
        orderId: req.orderId,
        status: 'CONFIRMED',
        occurredAt: p.updated_at.toISOString(),
      });
    } finally {
      await adapter.stop();
      recv.server.close();
    }
  });

  it('immediate answers (SUCCESS, FAIL, TIMEOUT_CHARGED) send no callback', async () => {
    const adapter = await startAdapter({ PAYMENT_TIMEOUT_DELAY_MS: '10' });
    try {
      for (const amount of [125000, 125090, 125093]) {
        const req = paymentRequest({ amountMinor: amount });
        await call(adapter.url, 'POST', '/payments', { body: req });
        assert.deepEqual(await callbacksOf(req.attemptId), [], `amount ${amount}`);
      }
    } finally {
      await adapter.stop();
    }
  });
});

describe('dispatcher', () => {
  it('sends the stored bytes, signed over exactly those bytes, with the payment correlationId; 200 -> DELIVERED', async () => {
    const recv = await startReceiver();
    const adapter = await startAdapter();
    try {
      const req = paymentRequest({ amountMinor: 125092, callbackUrl: recv.url }); // DELAYED_FAIL
      const corr = '7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14';
      await call(adapter.url, 'POST', '/payments', { body: req, headers: { 'X-Correlation-Id': corr } });
      await waitFor(async () => (await callbacksOf(req.attemptId))[0]?.status === 'DELIVERED', 6000, 'DELIVERED');
      const [cb] = await callbacksOf(req.attemptId);
      assert.equal(recv.got.length, 1);
      const d = recv.got[0];
      assert.equal(d.valid, true);
      assert.equal(d.raw, cb.body, 'the bytes sent are the stored body');
      assert.equal(d.correlationId, corr);
      assert.match(d.sig, /^[0-9a-f]{64}$/, 'lowercase hex');
      assert.equal(JSON.parse(d.raw).status, 'FAILED');
      assert.equal(cb.last_status, 200);
      assert.ok(cb.delivered_at);
    } finally {
      await adapter.stop();
      recv.server.close();
    }
  });

  it('5xx and connection errors are retried with the same providerEventId and bytes, signed again each try', async () => {
    const recv = await startReceiver([503, 500, 503, 503]);
    const adapter = await startAdapter();
    try {
      const req = paymentRequest({ amountMinor: 125091, callbackUrl: recv.url });
      await call(adapter.url, 'POST', '/payments', { body: req });
      await waitFor(async () => (await callbacksOf(req.attemptId))[0]?.status === 'DELIVERED', 10000, 'DELIVERED after retries');
      const [cb] = await callbacksOf(req.attemptId);
      assert.equal(recv.got.length, 5);
      assert.equal(cb.tries, 5);
      assert.ok(recv.got.every((d) => d.raw === cb.body && d.valid), 'same bytes, every try correctly signed');
      // back-off grows between tries (100, 200, 400, 800 ms)
      const gaps = recv.got.slice(1).map((d, i) => d.at - recv.got[i].at);
      assert.ok(gaps[3] > gaps[0], `gaps ${gaps}`);
    } finally {
      await adapter.stop();
      recv.server.close();
    }
  });

  it('a callback whose first try was 10 minutes ago is signed with a FRESH timestamp and accepted', async () => {
    const recv = await startReceiver([503]);
    const adapter = await startAdapter({ PAYMENT_CALLBACK_RETRY_BASE_MS: '2000' });
    try {
      const req = paymentRequest({ amountMinor: 125091, callbackUrl: recv.url });
      await call(adapter.url, 'POST', '/payments', { body: req });
      await waitFor(async () => recv.got.length === 1, 6000, 'first try');
      // pretend the event and its first try happened 10 minutes ago
      await pool.query(
        `UPDATE payments.callbacks SET created_at = now() - interval '10 minutes', next_try_at = now() WHERE attempt_id = $1`,
        [req.attemptId],
      );
      await waitFor(async () => (await callbacksOf(req.attemptId))[0]?.status === 'DELIVERED', 6000, 'DELIVERED');
      const ok = recv.got[recv.got.length - 1];
      assert.equal(ok.valid, true);
      assert.ok(Math.abs(Date.now() / 1000 - Number(ok.ts)) < 10, `timestamp ${ok.ts} is fresh`);
      // the same bytes with a 10-minute-old timestamp would be refused by the receiver
      const stale = await call(adapter.url, 'POST', `/admin/callbacks/${JSON.parse(ok.raw).providerEventId}/send`, {
        body: { mode: 'stale', staleSeconds: 600 },
      });
      assert.equal(stale.body.status, 401);
    } finally {
      await adapter.stop();
      recv.server.close();
    }
  });

  it('400 and 401 mark the callback DEAD and stop retrying', async () => {
    for (const code of [400, 401]) {
      const recv = await startReceiver([code]);
      const adapter = await startAdapter();
      try {
        const req = paymentRequest({ amountMinor: 125091, callbackUrl: recv.url });
        await call(adapter.url, 'POST', '/payments', { body: req });
        await waitFor(async () => (await callbacksOf(req.attemptId))[0]?.status === 'DEAD', 6000, 'DEAD');
        await sleep(800);
        assert.equal(recv.got.length, 1, `${code}: no retry after DEAD`);
        assert.equal((await callbacksOf(req.attemptId))[0].last_status, code);
      } finally {
        await adapter.stop();
        recv.server.close();
      }
    }
  });

  it('undelivered callbacks survive an adapter kill and are delivered by the next process', async () => {
    const recv = await startReceiver();
    const a = await spawnAdapter({ PAYMENT_CALLBACK_DISPATCH_ENABLED: 'false' });
    const reqs = [1, 2, 3].map(() => paymentRequest({ amountMinor: 125091, callbackUrl: recv.url }));
    try {
      for (const r of reqs) await call(a.url, 'POST', '/payments', { body: r });
      for (const r of reqs) await waitFor(async () => (await callbacksOf(r.attemptId)).length === 1, 5000, 'callback row');
    } finally {
      await new Promise((resolve) => {
        a.child.once('exit', resolve);
        a.child.kill('SIGKILL');
      });
    }
    assert.equal(recv.got.length, 0);
    for (const r of reqs) assert.equal((await callbacksOf(r.attemptId))[0].status, 'PENDING');
    const b = await spawnAdapter();
    try {
      for (const r of reqs) await waitFor(async () => (await callbacksOf(r.attemptId))[0].status === 'DELIVERED', 6000, 'DELIVERED');
      assert.equal(recv.got.length, 3);
    } finally {
      await new Promise((resolve) => {
        b.child.once('exit', resolve);
        b.child.kill('SIGKILL');
      });
      recv.server.close();
    }
  });
});

describe('test API: duplicate, forged and stale callbacks', () => {
  it('sends the stored callback again: duplicate accepted, forged and stale refused by a verifying receiver', async () => {
    const recv = await startReceiver();
    const adapter = await startAdapter();
    try {
      const req = paymentRequest({ amountMinor: 125091, callbackUrl: recv.url });
      await call(adapter.url, 'POST', '/payments', { body: req });
      await waitFor(async () => (await callbacksOf(req.attemptId))[0]?.status === 'DELIVERED', 6000, 'DELIVERED');
      const list = await call(adapter.url, 'GET', `/admin/callbacks?attemptId=${req.attemptId}`);
      assert.equal(list.body.items.length, 1);
      const id = list.body.items[0].providerEventId;
      const send = (mode) => call(adapter.url, 'POST', `/admin/callbacks/${id}/send`, { body: { mode } });
      assert.equal((await send('duplicate')).body.status, 200);
      assert.equal((await send('forged')).body.status, 401);
      assert.equal((await send('stale')).body.status, 401);
      assert.equal(recv.got.length, 4);
      assert.ok(recv.got.every((d) => JSON.parse(d.raw).providerEventId === id), 'always the same providerEventId');
    } finally {
      await adapter.stop();
      recv.server.close();
    }
  });

  it('is not mounted without the flag', async () => {
    const adapter = await startAdapter({ PAYMENT_ENABLE_TEST_API: 'false' });
    try {
      const r = await call(adapter.url, 'POST', `/admin/callbacks/7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14/send`, { body: { mode: 'forged' } });
      assert.equal(r.status, 404);
    } finally {
      await adapter.stop();
    }
  });
});

describe('logs', () => {
  it('never contain a signature, the callback secret or a callback body', async () => {
    const recv = await startReceiver([503]);
    const a = await spawnAdapter({ LOG_LEVEL: 'debug' });
    const req = paymentRequest({ amountMinor: 125091, callbackUrl: recv.url });
    try {
      await call(a.url, 'POST', '/payments', { body: req });
      await waitFor(async () => (await callbacksOf(req.attemptId))[0]?.status === 'DELIVERED', 6000, 'DELIVERED');
    } finally {
      await new Promise((resolve) => {
        a.child.once('exit', resolve);
        a.child.kill('SIGKILL');
      });
      recv.server.close();
    }
    const out = a.out.text;
    assert.ok(!out.includes(CALLBACK_SECRET), 'secret');
    for (const d of recv.got) assert.ok(!out.includes(d.sig), 'signature');
    assert.ok(!out.includes('"occurredAt"'), 'callback body');
    assert.match(out, /"event":"callback_delivered"/);
  });
});
