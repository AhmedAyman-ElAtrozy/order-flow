#!/usr/bin/env node
// Task 27: live observability checks against the four REAL services (scripts/observability.ps1
// starts, restarts and stops them between phases). Each phase records what it saw in
// <out>/state.json; the last phase ("final") evaluates every criterion and writes
// <out>/summary.json plus the scrapes it used.
//
//   node scripts/observability/obs.mjs --phase traffic|inventory-down|relay-stopped|kafka-down|
//        adapter-down|adapter-back|dead-callback|undelivered|final --out <dir>
//
// Metric endpoints (internal listeners, 127.0.0.1 only): gateway 9101, orchestrator 9102,
// inventory 9103 (/actuator/prometheus), adapter 9104.

import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { ROOT, USERS, readDevEnv, sql, sql1, http, raw, signCallback, sleep, waitFor } from '../security/lib.mjs';

const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i > 0 ? process.argv[i + 1] : d; };
const PHASE = arg('phase');
const OUT = arg('out', join(ROOT, '.run', 'obs'));
mkdirSync(OUT, { recursive: true });
const STATE = join(OUT, 'state.json');
const S = existsSync(STATE) ? JSON.parse(readFileSync(STATE, 'utf8')) : { scrapes: {}, notes: [] };
const save = () => writeFileSync(STATE, JSON.stringify(S, null, 2));

const env = readDevEnv();
const GW = 'http://127.0.0.1:3000';
const ORCH = 'http://127.0.0.1:8080';
const INV = 'http://127.0.0.1:8081';
const ENDPOINTS = {
  gateway: 'http://127.0.0.1:9101/metrics',
  orchestrator: 'http://127.0.0.1:9102/metrics',
  inventory: 'http://127.0.0.1:9103/actuator/prometheus',
  adapter: 'http://127.0.0.1:9104/metrics',
};

// ---- scraping and parsing ------------------------------------------------------------------
async function scrapeAll(label) {
  const out = {};
  for (const [svc, url] of Object.entries(ENDPOINTS)) {
    try {
      const r = await fetch(url, { signal: AbortSignal.timeout(10000) });
      const text = await r.text();
      if (r.status === 200) {
        writeFileSync(join(OUT, `scrape-${label}-${svc}.txt`), text);
        out[svc] = text;
      }
    } catch { /* service down in this phase */ }
  }
  S.scrapes[label] = Object.keys(out);
  return out;
}
const readScrape = (label, svc) => {
  const f = join(OUT, `scrape-${label}-${svc}.txt`);
  return existsSync(f) ? readFileSync(f, 'utf8') : '';
};

// series: "name{labels}" -> value. Prometheus text format, one sample per line.
function parse(text) {
  const series = new Map();
  for (const line of text.split('\n')) {
    if (!line || line.startsWith('#')) continue;
    const m = /^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{.*\})?\s+(\S+)(\s+\d+)?\s*$/.exec(line);
    if (m) series.set(`${m[1]}${m[2] ?? ''}`, Number(m[3]));
  }
  return series;
}
// sum of every series of a metric whose labels contain all of `want` (e.g. 'outcome="dlq"')
function sum(text, name, ...want) {
  let s = 0;
  let found = false;
  for (const [k, v] of parse(text)) {
    const base = k.split('{')[0];
    if (base !== name) continue;
    if (want.every((w) => k.includes(w))) { s += Number.isFinite(v) ? v : 0; found = true; }
  }
  return found ? s : null;
}

// ---- helpers -------------------------------------------------------------------------------
async function login(user, password) {
  const r = await http('POST', `${GW}/auth/login`, { body: { username: user, password: password ?? env[`IDENTITY_SEED_PASSWORD_${user.toUpperCase()}`] } });
  if (r.status !== 200) throw new Error(`login ${user}: ${r.status}`);
  return r.json.accessToken;
}
async function order(token, price, qty = 1) {
  const r = await http('POST', `${GW}/orders`, { token, headers: { 'Idempotency-Key': `obs-${randomUUID()}` },
    body: { items: [{ sku: S.sku, quantity: qty, unitPriceMinor: price }], currency: 'EGP' } });
  if (r.status !== 201) throw new Error(`POST /orders ${r.status} ${r.text}`);
  return { id: r.json.orderId, correlationId: r.headers.get('x-correlation-id') };
}
const statusOf = (id) => sql1(env, `SELECT status || coalesce('/' || status_reason, '') FROM orders.orders WHERE id = '${id}';`);
const FINAL = /^(CONFIRMED|CANCELLED|REJECTED_OUT_OF_STOCK)/;
async function waitFinal(ids, seconds) {
  return waitFor(seconds, () => ids.every((id) => FINAL.test(statusOf(id) ?? '')));
}
function produce(topic, key, value) {
  execFileSync('docker', ['compose', '-f', 'docker-compose.yml', '-f', 'docker-compose.dev.yml', 'exec', '-T', 'kafka',
    '/opt/kafka/bin/kafka-console-producer.sh', '--bootstrap-server', 'kafka:19092', '--topic', topic,
    '--producer-property', 'acks=all', '--property', 'parse.key=true', '--property', 'key.separator=|'],
  { cwd: ROOT, input: `${key}|${value}\n`, stdio: ['pipe', 'ignore', 'ignore'] });
}
async function postCallback(body, ts, secret) {
  return http('POST', `${ORCH}/internal/payment-callbacks`, { rawBody: body,
    headers: { 'X-OF-Timestamp': String(ts), 'X-OF-Signature': signCallback(secret, String(ts), body) } });
}

// ================================================================================================
const phases = {
  async traffic() {
    S.sku = `SKU-OBS-${randomUUID().slice(0, 6).toUpperCase()}`;
    const seed = await http('PUT', `${INV}/test/stock/${S.sku}`, { body: { available: 100000 } });
    if (seed.status !== 200) throw new Error(`seed ${seed.status}`);
    S.alice = await login('alice');
    S.bob = await login('bob');
    await scrapeAll('s0');

    // 1. the traced order: SUCCESS (total ends in 00), followed to COMMITTED
    const t = await order(S.alice, 100, 2);
    S.trace = t;
    const done = await waitFor(60, async () => statusOf(t.id) === 'CONFIRMED'
      && (await http('GET', `${INV}/test/reservations/${t.id}`)).json?.status === 'COMMITTED');
    if (!done) throw new Error('traced order did not reach CONFIRMED + COMMITTED');

    // 2. 50 more orders: 40 SUCCESS, 8 DELAYED_SUCCESS (callback), 2 TIMEOUT_CHARGED (UNKNOWN, then reconciled)
    const ids = [];
    for (let i = 0; i < 50; i++) {
      const price = i < 40 ? 100 : i < 48 ? 1091 : 1093;
      ids.push((await order(i % 2 ? S.bob : S.alice, price)).id);
    }
    S.fifty = ids;
    // a stuck-UNKNOWN sample while the TIMEOUT_CHARGED ones are still unresolved is taken in
    // adapter-down (deterministic); here they must simply resolve
    if (!(await waitFinal(ids, 120))) throw new Error('the 50 orders did not all finish');

    // 3. callbacks: a duplicate (re-signed), a forged and a stale one, for a delivered callback
    const [pev, attemptId, orderId] = sql(env, `SELECT provider_event_id, attempt_id, order_id FROM orders.callback_inbox WHERE order_id IN (${ids.map((x) => `'${x}'`).join(',')}) LIMIT 1;`)[0];
    const body = JSON.stringify({ providerEventId: pev, attemptId, orderId, status: 'CONFIRMED', occurredAt: new Date().toISOString() });
    const now = Math.floor(Date.now() / 1000);
    S.callbacks = {
      duplicate: (await postCallback(body, now, env.PAYMENT_CALLBACK_SECRET)).status,
      forged: (await postCallback(body, now, 'not-the-secret-0123456789-0123456789-abc')).status,
      stale: (await postCallback(body, now - 400, env.PAYMENT_CALLBACK_SECRET)).status,
    };

    // 4. poison on both topics -> both DLQs
    produce('orderflow.orders.v1', randomUUID(), '{"eventId": not-json');
    const k = randomUUID();
    produce('orderflow.inventory.v1', k, JSON.stringify({ type: 'InventoryReserved', version: 1, occurredAt: '2026-12-06T10:00:00.000Z', orderId: k, correlationId: k, causationId: k, producer: 'inventory', data: {} }));

    // 5. login limit (the harness sets a login bucket of 5): 7 wrong passwords -> 429
    S.logins = [];
    for (let i = 0; i < 7; i++) S.logins.push((await http('POST', `${GW}/auth/login`, { body: { username: 'alice', password: 'wrong-password-123' } })).status);

    // 6. a CR inside a header (raw socket): must never split a log line
    S.injection = (await raw(3000, `GET /orders/${t.id} HTTP/1.1\r\nHost: 127.0.0.1\r\nAuthorization: Bearer ${S.alice}\r\nX-Correlation-Id: abc\rINJECTED-0bad0bad`)).status;
    await sleep(3000);
    await scrapeAll('s1');
  },

  // Inventory is down: an order stays PENDING and the expiry worker cancels it (ORDER_EXPIRY_AFTER=6s)
  async 'inventory-down'() {
    const o = await order(S.alice, 100);
    S.expired = o.id;
    S.expiredStatus = (await waitFor(40, () => statusOf(o.id) === 'CANCELLED/EXPIRED')) ? 'CANCELLED/EXPIRED' : statusOf(o.id);
  },

  // Inventory runs with its relay OFF: its outbox fills up and ages (a stopped relay)
  async 'relay-stopped'() {
    const a = await order(S.alice, 100);
    const b = await order(S.bob, 100);
    S.relayStoppedOrders = [a.id, b.id];
    await waitFor(60, () => Number(sql1(env, `SELECT count(*) FROM inventory.outbox WHERE published_at IS NULL AND msg_key IN ('${a.id}','${b.id}');`)) >= 2);
    await sleep(4000);
    await scrapeAll('s2');
  },

  // Kafka is down: both relays fail to publish (Inventory's relay restarted ON with rows waiting).
  // A send waits for the broker up to its delivery timeout before it fails and is counted: 30 s
  // in the Orchestrator, 10 s + 5 s in Inventory (the driver sets INVENTORY_RELAY_SEND_TIMEOUT_MS).
  async 'kafka-down'() {
    const o = await order(S.alice, 100);
    S.kafkaDownOrder = o.id;
    await sleep(40000);
    await scrapeAll('s3');
  },

  // the adapter is down: the order goes UNKNOWN, the reconciler's checks fail, its hourly budget
  // (PAYMENT_RECONCILE_MAX_PER_HOUR=2) runs out, and the attempt counts as stuck (METRICS_STUCK_UNKNOWN_AFTER=3s)
  async 'adapter-down'() {
    await waitFinal([...S.relayStoppedOrders, S.kafkaDownOrder], 120);
    const o = await order(S.alice, 100);
    S.unknownOrder = o.id;
    await waitFor(30, () => statusOf(o.id) === 'PAYMENT_UNKNOWN');
    await sleep(20000);
    await scrapeAll('s4');
  },

  // adapter back: an ops_admin reconciles the stuck order by hand (bypasses the hourly budget)
  async 'adapter-back'() {
    const olga = await login('olga');
    const r = await http('POST', `${GW}/admin/orders/${S.unknownOrder}/reconcile`, { token: olga });
    S.manualReconcile = `${r.status} ${r.json?.paymentStatus ?? ''}`;
    await waitFinal([S.unknownOrder], 60);
  },

  // the Orchestrator runs with a WRONG callback secret: the adapter's callback is rejected (401)
  // and marked DEAD; a PENDING check later confirms the order through GET
  async 'dead-callback'() {
    const o = await order(S.alice, 1091);
    S.deadOrder = o.id;
    const dead = await waitFor(40, () => Number(sql1(env, `SELECT count(*) FROM payments.callbacks c JOIN payments.payments p ON p.attempt_id = c.attempt_id WHERE p.order_id = '${o.id}' AND c.status = 'DEAD';`)) === 1);
    S.deadSeen = dead;
    // the callback is DEAD; the PENDING check (PAYMENT_PENDING_CHECK_AFTER) settles the order through GET
    S.deadOrderFinal = await waitFor(60, () => statusOf(o.id) === 'CONFIRMED');
    await scrapeAll('s5');
  },

  // the Orchestrator runs with a WRONG service token: the adapter answers 401, the attempt goes
  // UNKNOWN with alert ADAPTER_REJECTED (a misconfiguration, never a decline)
  async rejected() {
    const o = await order(S.alice, 100);
    S.rejectedOrder = o.id;
    S.rejectedSeen = await waitFor(30, () => sql1(env, `SELECT coalesce(alert, '-') FROM orders.payment_attempts WHERE order_id = '${o.id}';`) === 'ADAPTER_REJECTED');
    await scrapeAll('s5b');
  },

  // create a DELAYED_SUCCESS order, then (in the driver) the Orchestrator is killed before the
  // callback is due: the adapter retries a refused connection past PAYMENT_CALLBACK_ALERT_AFTER_TRIES
  async undelivered() {
    const o = await order(S.alice, 1091);
    S.undeliveredOrder = o.id;
    await waitFor(30, () => statusOf(o.id) === 'PAYMENT_PENDING');
  },

  // Redis is down: the gateway still answers (fail open) and counts it
  async 'redis-down'() {
    S.redisDownReads = [];
    for (let i = 0; i < 3; i++) S.redisDownReads.push((await http('GET', `${GW}/orders/${S.trace.id}`, { token: S.alice })).status);
  },

  // trace-order.ps1 -Json output (written by the driver) for the traced order
  async trace() {
    const lines = readFileSync(join(OUT, 'trace.jsonl'), 'utf8').split('\n').filter((l) => l.trim().startsWith('{')).map((l) => JSON.parse(l));
    const corr = S.trace.correlationId;
    const svcOf = (s) => ({ 'api-identity': 'gateway', 'order-orchestrator': 'orchestrator', inventory: 'inventory', 'payment-adapter': 'adapter' }[s] ?? s);
    const withCorr = new Set(lines.filter((l) => l.correlationId === corr).map((l) => svcOf(l.service)));
    const steps = [
      // the gateway logs a request when it completes, so its line follows "order created"
      ['order created', (l) => svcOf(l.service) === 'orchestrator' && l.message === 'order created'],
      ['gateway answered POST /orders', (l) => svcOf(l.service) === 'gateway' && l.message === 'request' && /path=\/orders\b/.test(l.extra) && /method=POST/.test(l.extra)],
      ['inventory reserved', (l) => svcOf(l.service) === 'inventory' && /outcome=RESERVED/.test(l.message)],
      ['payment initiated', (l) => svcOf(l.service) === 'orchestrator' && l.message.startsWith('payment initiated')],
      ['payment created at the adapter', (l) => svcOf(l.service) === 'adapter' && l.message === 'payment created'],
      ['payment confirmed (answer stored)', (l) => svcOf(l.service) === 'orchestrator' && l.message === 'payment answer stored' && /answer=CONFIRMED/.test(l.extra)],
      ['inventory commit', (l) => svcOf(l.service) === 'inventory' && /outcome=COMMITTED/.test(l.message)],
    ];
    const at = steps.map(([name, f]) => ({ name, i: lines.findIndex(f), ts: lines.find(f)?.timestamp ?? null }));
    const found = at.every((s) => s.i >= 0);
    const inOrder = found && at.every((s, k) => k === 0 || (Date.parse(s.ts) >= Date.parse(at[k - 1].ts) && s.i > at[k - 1].i));
    const all4 = ['gateway', 'orchestrator', 'inventory', 'adapter'].every((s) => withCorr.has(s));
    S.traceCheck = { lines: lines.length, servicesWithCorrelationId: [...withCorr].sort(), steps: at.map(({ name, ts }) => ({ name, ts })), found, inOrder, all4 };
    const sm = JSON.parse(readFileSync(join(OUT, 'summary.json'), 'utf8'));
    sm.checks.push({ id: 'T1', what: 'the correlationId of the traced order appears in gateway, orchestrator, inventory and adapter logs',
      result: all4 ? 'PASS' : 'FAIL', seen: [...withCorr].sort().join(',') });
    sm.checks.push({ id: 'T2', what: 'key steps in time order: order created, gateway answered, reserved, payment initiated, adapter payment, confirmed, commit',
      result: inOrder ? 'PASS' : 'FAIL', seen: at.map((s) => `${s.name}@${s.ts ?? 'missing'}`).join(' | ') });
    sm.trace = { ...sm.trace, ...S.traceCheck };
    sm.totals = { pass: sm.checks.filter((c) => c.result === 'PASS').length, fail: sm.checks.filter((c) => c.result === 'FAIL').length };
    writeFileSync(join(OUT, 'summary.json'), JSON.stringify(sm, null, 2));
    console.log(`trace: ${lines.length} lines; services with the correlationId: ${[...withCorr].join(', ')}; steps in order: ${inOrder}`);
    if (!all4 || !inOrder) process.exitCode = 1;
  },

  async final() {
    // the rejected order used up its hourly checks while the token was wrong: ops reconcile it
    const olga = await login('olga');
    S.rejectedReconcile = (await http('POST', `${GW}/admin/orders/${S.rejectedOrder}/reconcile`, { token: olga })).status;
    await waitFinal([S.deadOrder, S.undeliveredOrder, S.expired, S.rejectedOrder], 180);
    S.finalStatuses = Object.fromEntries([S.deadOrder, S.undeliveredOrder, S.expired, S.unknownOrder, S.rejectedOrder].map((id) => [id, statusOf(id)]));
    await sleep(2000);
    await scrapeAll('s6');
    // the metrics are NOT on the public gateway port
    S.publicMetrics = {
      metrics: (await http('GET', `${GW}/metrics`)).status,
      actuator: (await http('GET', `${GW}/actuator/prometheus`)).status,
    };
    evaluate();
  },
};

// ================================================================================================
function evaluate() {
  const sc = (label, svc) => readScrape(label, svc);
  const checks = [];
  const add = (id, what, ok, seen) => checks.push({ id, what, result: ok ? 'PASS' : 'FAIL', seen: String(seen) });
  const d = (svc, name, from, to, ...want) => {
    const a = sum(sc(from, svc), name, ...want) ?? 0;
    const b = sum(sc(to, svc), name, ...want);
    return b === null ? null : b - a;
  };
  const moved = (id, svc, name, from, to, ...want) => {
    const delta = d(svc, name, from, to, ...want);
    add(id, `${name}${want.length ? `{${want.join(',')}}` : ''} rises (${from} -> ${to})`, delta !== null && delta > 0, delta === null ? 'absent' : `+${delta}`);
  };
  const atLeast = (id, svc, label, name, min, ...want) => {
    const v = sum(sc(label, svc), name, ...want);
    add(id, `${name}${want.length ? `{${want.join(',')}}` : ''} >= ${min} at ${label}`, v !== null && v >= min, v === null ? 'absent' : v);
  };
  // gateway
  moved('M-gw-1', 'gateway', 'gateway_http_requests_total', 's0', 's1');
  moved('M-gw-2', 'gateway', 'gateway_http_request_duration_seconds_count', 's0', 's1');
  moved('M-gw-3', 'gateway', 'gateway_rate_limit_rejections_total', 's0', 's1', 'bucket="login"');
  moved('M-gw-4', 'gateway', 'gateway_rate_limit_fail_open_total', 's0', 's6');
  atLeast('M-gw-5', 'gateway', 's6', 'gateway_db_pool_connections', 1, 'state="total"');
  atLeast('M-gw-6', 'gateway', 's6', 'gateway_process_cpu_seconds_total', 0);
  // orchestrator
  moved('M-or-1', 'orchestrator', 'orchestrator_http_requests_total', 's0', 's1', 'route="/orders"');
  moved('M-or-2', 'orchestrator', 'orchestrator_http_request_duration_seconds_count', 's0', 's1');
  moved('M-or-3', 'orchestrator', 'orchestrator_orders_created_total', 's0', 's1');
  moved('M-or-4', 'orchestrator', 'orchestrator_order_transitions_total', 's0', 's1', 'to="CONFIRMED"');
  atLeast('M-or-5', 'orchestrator', 's3', 'orchestrator_outbox_unpublished', 1);
  atLeast('M-or-6', 'orchestrator', 's3', 'orchestrator_outbox_oldest_unpublished_age_seconds', 5);
  moved('M-or-7', 'orchestrator', 'orchestrator_relay_publish_errors_total', 's1', 's3');
  atLeast('M-or-8', 'orchestrator', 's1', 'orchestrator_relay_leader', 1);
  moved('M-or-9', 'orchestrator', 'orchestrator_kafka_records_total', 's0', 's1', 'outcome="applied"');
  moved('M-or-10', 'orchestrator', 'orchestrator_kafka_records_total', 's0', 's1', 'outcome="dlq"');
  moved('M-or-11', 'orchestrator', 'orchestrator_dlq_forwards_total', 's0', 's1');
  atLeast('M-or-12', 'orchestrator', 's4', 'orchestrator_payment_attempts_open', 1, 'status="UNKNOWN"');
  moved('M-or-13', 'orchestrator', 'orchestrator_payment_outcomes_total', 's0', 's1', 'status="CONFIRMED"');
  moved('M-or-14', 'orchestrator', 'orchestrator_callbacks_received_total', 's0', 's1', 'result="applied"');
  moved('M-or-15', 'orchestrator', 'orchestrator_callbacks_received_total', 's0', 's1', 'result="duplicate"');
  moved('M-or-16', 'orchestrator', 'orchestrator_callbacks_received_total', 's0', 's1', 'result="rejected_signature"');
  moved('M-or-17', 'orchestrator', 'orchestrator_callbacks_received_total', 's0', 's1', 'result="rejected_timestamp"');
  // the reconciler confirms the order whose callback was refused (dead-callback phase)
  atLeast('M-or-18', 'orchestrator', 's5', 'orchestrator_reconciler_checks_total', 1, 'outcome="confirmed"');
  moved('M-or-19', 'orchestrator', 'orchestrator_reconciler_checks_total', 's1', 's4', 'outcome="error"');
  atLeast('M-or-20', 'orchestrator', 's4', 'orchestrator_payment_attempts_stuck_unknown', 1);
  atLeast('M-or-21', 'orchestrator', 's4', 'orchestrator_reconcile_budget_exhausted_total', 1);
  // counters restart with the process: read it before the Orchestrator's first restart
  atLeast('M-or-22', 'orchestrator', 's2', 'orchestrator_expiry_cancellations_total', 1);
  atLeast('M-or-23', 'orchestrator', 's6', 'orchestrator_db_pool_connections', 1, 'state="max"');
  atLeast('M-or-24', 'orchestrator', 's6', 'go_goroutines', 1);
  atLeast('M-or-26', 'orchestrator', 's5b', 'orchestrator_adapter_rejected_total', 1);
  atLeast('M-or-25', 'orchestrator', 's4', 'orchestrator_payment_attempts_unknown_oldest_age_seconds', 3);
  // inventory
  moved('M-in-1', 'inventory', 'inventory_kafka_records_total', 's0', 's1', 'outcome="applied"');
  moved('M-in-2', 'inventory', 'inventory_kafka_records_total', 's0', 's1', 'outcome="dlq"');
  moved('M-in-3', 'inventory', 'inventory_dlq_forwards_total', 's0', 's1');
  atLeast('M-in-4', 'inventory', 's2', 'inventory_outbox_unpublished', 2);
  atLeast('M-in-5', 'inventory', 's2', 'inventory_outbox_oldest_unpublished_age_seconds', 2);
  atLeast('M-in-6', 'inventory', 's3', 'inventory_relay_publish_errors_total', 1);
  // Alert condition RelayPublishErrors (ops/alerts.yml): rate(*_relay_publish_errors_total[5m]) > 0.
  // Evaluated on the scraped samples: a rate over two samples of ONE process (s1 and s3 are less
  // than 5 minutes apart) is > 0 exactly when the counter increased between them. Inventory was
  // restarted at the start of the Kafka outage, so its counter started at 0 there.
  {
    const orch = d('orchestrator', 'orchestrator_relay_publish_errors_total', 's1', 's3');
    const inv = sum(sc('s3', 'inventory'), 'inventory_relay_publish_errors_total');
    add('A-relay-or', 'alert RelayPublishErrors condition true for the Orchestrator during the Kafka outage (increase s1 -> s3 > 0)',
      orch !== null && orch > 0, orch === null ? 'absent' : `increase=${orch}`);
    add('A-relay-in', 'alert RelayPublishErrors condition true for Inventory during the Kafka outage (increase since its restart > 0)',
      inv !== null && inv > 0, inv === null ? 'absent' : `increase=${inv}`);
  }
  atLeast('M-in-7', 'inventory', 's1', 'inventory_relay_leader', 1);
  atLeast('M-in-8', 'inventory', 's6', 'hikaricp_connections', 1);
  atLeast('M-in-9', 'inventory', 's6', 'jvm_memory_used_bytes', 1);
  moved('M-in-10', 'inventory', 'http_server_requests_seconds_count', 's0', 's1');
  // adapter
  moved('M-pa-1', 'adapter', 'payment_adapter_http_requests_total', 's0', 's1', 'route="/payments"');
  moved('M-pa-2', 'adapter', 'payment_adapter_charges_total', 's0', 's1');
  moved('M-pa-3', 'adapter', 'payment_adapter_payments_created_total', 's0', 's1', 'scenario="DELAYED_SUCCESS"');
  moved('M-pa-4', 'adapter', 'payment_adapter_callbacks_delivered_total', 's0', 's1');
  atLeast('M-pa-5', 'adapter', 's5', 'payment_adapter_callbacks', 1, 'status="DEAD"');
  atLeast('M-pa-6', 'adapter', 's6', 'payment_adapter_callbacks_undelivered_total', 1);
  atLeast('M-pa-7', 'adapter', 's6', 'payment_adapter_db_pool_connections', 1, 'state="total"');
  atLeast('M-pa-8', 'adapter', 's6', 'payment_adapter_process_cpu_seconds_total', 0);

  // cardinality: no label value is an id; the series count does not grow with the number of orders
  const UUID = /"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"/i;
  for (const svc of Object.keys(ENDPOINTS)) {
    const texts = ['s0', 's1', 's6'].map((l) => sc(l, svc));
    const idLabels = texts.reduce((n, t) => n + t.split('\n').filter((l) => !l.startsWith('#') && UUID.test(l)).length, 0);
    const c1 = parse(texts[1]).size;
    const c6 = parse(texts[2]).size;
    // between s1 (after 51 orders) and s6 (after 7 more orders and 6 outages) only new
    // outcome/status label values may appear, never one series per order
    add(`C-${svc}`, `${svc}: no label value is a UUID; series count bounded (s1 -> s6)`, idLabels === 0 && c6 - c1 < 60 && c6 < 2500, `uuidLabels=${idLabels} series s1=${c1} s6=${c6}`);
  }
  add('R17', 'metrics not reachable through the public gateway port', S.publicMetrics.metrics === 404 && S.publicMetrics.actuator === 404,
    `/metrics ${S.publicMetrics.metrics}, /actuator/prometheus ${S.publicMetrics.actuator}`);
  add('X-callbacks', 'duplicate 200, forged 401, stale 401', S.callbacks.duplicate === 200 && S.callbacks.forged === 401 && S.callbacks.stale === 401, JSON.stringify(S.callbacks));
  add('X-final', 'every order of the run ended final (no stuck order)', Object.values(S.finalStatuses).every((s) => FINAL.test(s ?? '')), JSON.stringify(S.finalStatuses));

  const summary = { finishedAt: new Date().toISOString(), trace: S.trace, checks, notes: S.notes,
    totals: { pass: checks.filter((c) => c.result === 'PASS').length, fail: checks.filter((c) => c.result === 'FAIL').length } };
  writeFileSync(join(OUT, 'summary.json'), JSON.stringify(summary, null, 2));
  for (const c of checks) console.log(`${c.result === 'PASS' ? '\x1b[32mPASS' : '\x1b[31mFAIL'}\x1b[0m ${c.id.padEnd(12)} ${c.what}  [${c.seen}]`);
  console.log(`metrics checks: ${summary.totals.pass} PASS, ${summary.totals.fail} FAIL`);
  if (summary.totals.fail) process.exitCode = 1;
}

if (!phases[PHASE]) { console.error(`unknown --phase ${PHASE}`); process.exit(2); }
phases[PHASE]().then(() => { save(); console.log(`phase ${PHASE} done`); }).catch((err) => {
  S.notes.push(`phase ${PHASE} aborted: ${err.message}`);
  save();
  console.error(`phase ${PHASE} aborted: ${err.message}`);
  process.exitCode = 2;
});
