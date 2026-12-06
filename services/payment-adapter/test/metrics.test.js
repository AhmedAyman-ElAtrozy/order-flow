'use strict';

// Task 27: the adapter's metrics on their own listener, labelled by route TEMPLATE (never
// an attemptId), moving when a payment is charged, and absent from the API port.
const { describe, it, before, after } = require('node:test');
const assert = require('node:assert/strict');
const { startAdapter, call, paymentRequest } = require('./helpers');

const METRICS_PORT = 19104;

describe('metrics', () => {
  let a;
  before(async () => {
    a = await startAdapter({ METRICS_PORT: String(METRICS_PORT) });
  });
  after(async () => {
    await a.stop();
  });

  const scrape = async () => {
    const r = await fetch(`http://127.0.0.1:${METRICS_PORT}/metrics`);
    assert.equal(r.status, 200);
    assert.match(r.headers.get('content-type'), /^text\/plain/);
    return r.text();
  };
  const value = (text, series) => {
    const line = text.split('\n').find((l) => l.startsWith(series + ' '));
    return line ? Number(line.split(' ')[1]) : NaN;
  };

  it('counts a charge and labels requests by route template, never the attemptId', async () => {
    const before = value(await scrape(), 'payment_adapter_charges_total');
    const req = paymentRequest({ amountMinor: 125000 }); // SUCCESS: charged once
    assert.equal((await call(a.url, 'POST', '/payments', { body: req })).status, 200);
    assert.equal((await call(a.url, 'GET', `/payments/${req.attemptId}`)).status, 200);
    const text = await scrape();
    assert.equal(value(text, 'payment_adapter_charges_total'), before + 1);
    assert.ok(text.includes('payment_adapter_http_requests_total{route="/payments/:attemptId",method="GET",status_class="2xx"}'));
    assert.ok(text.includes('payment_adapter_payments_created_total{scenario="SUCCESS"}'));
    assert.ok(text.includes('payment_adapter_callbacks{status="DEAD"}'));
    assert.ok(text.includes('payment_adapter_metrics_db_up 1'));
    assert.ok(!text.includes(req.attemptId), 'no attemptId in any label');
    assert.ok(!text.includes(req.orderId), 'no orderId in any label');
  });

  it('is not served on the API port', async () => {
    const r = await call(a.url, 'GET', '/metrics');
    assert.equal(r.status, 404);
  });

  it('answers 404 for anything but GET /metrics on the metrics port', async () => {
    assert.equal((await fetch(`http://127.0.0.1:${METRICS_PORT}/`)).status, 404);
    assert.equal((await fetch(`http://127.0.0.1:${METRICS_PORT}/metrics`, { method: 'POST' })).status, 404);
  });
});
