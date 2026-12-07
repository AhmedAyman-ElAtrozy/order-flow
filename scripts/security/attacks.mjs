#!/usr/bin/env node
// Task 25: authorization (BOLA/IDOR), token, injection, forged-call, abuse and leakage
// attacks against the REAL running services. Each attack is a named test (A1, B2c, ...);
// docs/security-checklist.md refers to these names and scripts/security/check-checklist.mjs
// verifies that every name it cites exists here and passed in the last run.
//
//   node scripts/security/attacks.mjs --phase main|payments|down|limits --out <dir>
//
// Phases (scripts/security.ps1 starts and restarts the services between them):
//   main      Orchestrator payment initiator OFF (orders stay STOCK_RESERVED, so a cancel
//             would really change them), gateway with the harness's raised rate limits:
//             A, B, C, D (direct Orchestrator calls), E4 (invalid-token burst), E5 (login timing)
//   payments  initiator ON: D (signed callbacks, adapter routes, callbackUrl)
//   down      Orchestrator stopped: the gateway's 503 must be the generic contract body
//   limits    gateway restarted with the DEFAULT rate limits: E1-E3
//
// "Must fail" means rejected AND no state change, proven by admin SQL after the attack.
// Nothing secret is written to the results: statuses, counts and short evidence only.

import { mkdirSync, readFileSync, writeFileSync, existsSync } from 'node:fs';
import { generateKeyPairSync, randomUUID } from 'node:crypto';
import { join } from 'node:path';
import {
  ROOT, USERS, readDevEnv, sql, sql1, http, raw, errorResponses, rs256, hs256, unsigned,
  devKeys, signCallback, sleep, waitFor, transportRetries,
} from './lib.mjs';

const arg = (n, d) => { const i = process.argv.indexOf(`--${n}`); return i > 0 ? process.argv[i + 1] : d; };
const PHASE = arg('phase', 'main');
const OUT = arg('out', join(ROOT, '.run', 'security'));
mkdirSync(OUT, { recursive: true });

const GW = 'http://127.0.0.1:3000';
const ORCH = 'http://127.0.0.1:8080';
const INV = 'http://127.0.0.1:8081';
const PAY = 'http://127.0.0.1:8083';
const env = readDevEnv();
const ISS = env.JWT_ISSUER || 'orderflow-api-identity';
const AUD = env.JWT_AUDIENCE || 'orderflow';
const STATE_FILE = join(OUT, 'state.json');

const results = [];
function rec(id, title, expected, seen, pass, evidence = '') {
  results.push({ id, phase: PHASE, title, expected, seen: String(seen), result: pass ? 'PASS' : 'FAIL', evidence });
  const c = pass ? '\x1b[32m' : '\x1b[31m';
  console.log(`${c}${pass ? 'PASS' : 'FAIL'}\x1b[0m ${id.padEnd(8)} ${title}  [expected ${expected}, saw ${seen}] ${evidence}`);
}

async function login(user, password) {
  const r = await http('POST', `${GW}/auth/login`, { body: { username: user, password: password ?? env[`IDENTITY_SEED_PASSWORD_${user.toUpperCase()}`] } });
  if (r.status !== 200) throw new Error(`login ${user}: ${r.status}`);
  return r.json.accessToken;
}

const orderState = (id) => {
  const row = sql(env, `SELECT status, cancel_requested, updated_at, (SELECT count(*) FROM orders.order_history h WHERE h.order_id = o.id),
     (SELECT count(*) FROM orders.outbox x WHERE x.msg_key = o.id::text) FROM orders.orders o WHERE id = '${id}';`)[0];
  return row ? row.join('|') : 'none';
};
const ordersOf = (customer) => Number(sql1(env, `SELECT count(*) FROM orders.orders WHERE customer_id = '${customer}';`));
const leaksOrder = (r, ...needles) => needles.some((n) => n && r.text.toLowerCase().includes(String(n).toLowerCase()));

async function newOrder(token, sku, qty, price, key) {
  const r = await http('POST', `${GW}/orders`, {
    token, headers: { 'Idempotency-Key': key ?? `sec-${randomUUID()}` },
    body: { items: [{ sku, quantity: qty, unitPriceMinor: price }], currency: 'EGP' },
  });
  if (r.status !== 201) throw new Error(`POST /orders: ${r.status} ${r.text}`);
  return r.json;
}

const statusOf = (id) => sql1(env, `SELECT status FROM orders.orders WHERE id = '${id}';`);

function save(extra = {}) {
  writeFileSync(join(OUT, `${PHASE}.json`), JSON.stringify({
    phase: PHASE, finishedAt: new Date().toISOString(), results, ...extra,
    transportRetries: { ...transportRetries }, // Task 31: stale keep-alive sockets retried once (lib.mjs)
    errorResponses: errorResponses.map((e) => ({ ...e, text: e.text.slice(0, 400) })),
  }, null, 2));
}

// ================================================================================================
async function phaseMain() {
  const S = {};
  S.sku = `SKU-SEC-${randomUUID().slice(0, 6).toUpperCase()}-A`;
  const seed = await http('PUT', `${INV}/test/stock/${S.sku}`, { body: { available: 1000 } });
  if (seed.status !== 200) throw new Error(`seed stock: ${seed.status}`);
  const alice = await login('alice');
  const bob = await login('bob');
  const sam = await login('sam');
  const olga = await login('olga');
  S.keyA = `sec-a-${randomUUID()}`;
  const oR = (await newOrder(alice, S.sku, 1, 1000, S.keyA)).orderId;       // A's victim order
  const oC = (await newOrder(alice, S.sku, 1, 1000)).orderId;               // A's own-cancel control
  const oB = (await newOrder(bob, S.sku, 1, 1000)).orderId;                 // B's own order
  Object.assign(S, { oR, oC, oB });
  const reserved = await waitFor(60, () => [oR, oC, oB].every((id) => statusOf(id) === 'STOCK_RESERVED'));
  if (!reserved) throw new Error('setup: orders did not reach STOCK_RESERVED (is the payment initiator off?)');
  writeFileSync(STATE_FILE, JSON.stringify(S));
  const before = orderState(oR);
  const bobOrders0 = ordersOf(USERS.bob);

  // ---------------- A. Cross-user (BOLA / IDOR) --------------------------------------------------
  for (const [base, sfx] of [[GW, ''], [ORCH, 'd']]) {
    const where = base === GW ? 'gateway' : 'orchestrator direct';
    let r = await http('GET', `${base}/orders/${oR}`, { token: bob });
    rec(`A1${sfx}`, `customer B reads A's order (${where})`, '404, no data', r.status, r.status === 404 && !leaksOrder(r, USERS.alice, 'STOCK_RESERVED', 'items'));
    r = await http('GET', `${base}/orders/${oR}/history`, { token: bob });
    rec(`A2${sfx}`, `customer B reads A's history (${where})`, '404, no data', r.status, r.status === 404 && !leaksOrder(r, 'OrderCreated', 'entries'));
    r = await http('POST', `${base}/orders/${oR}/cancel`, { token: bob });
    const after = orderState(oR);
    rec(`A3${sfx}`, `customer B cancels A's order (${where})`, '404, order unchanged', `${r.status}, ${after === before ? 'unchanged' : 'CHANGED'}`,
      r.status === 404 && after === before, `state=${after.split('|').slice(0, 2).join(',')}`);
    const variants = [oR.toUpperCase(), `{${oR}}`, `urn:uuid:${oR}`, oR.replace(/-/g, ''), ` ${oR}`, `${oR} `, `${oR}%00`, `${oR}/`, `0${oR}`, `${oR}%0a`, `%20${oR}`];
    const seen = [];
    let ok = true;
    for (const v of variants) {
      const path = v.includes('%') ? v : encodeURIComponent(v).replace(/%2F$/, '/');
      const g = await http('GET', `${base}/orders/${path}`, { token: bob });
      seen.push(g.status);
      if (g.status !== 404 || leaksOrder(g, USERS.alice, 'STOCK_RESERVED')) ok = false;
      const c = await http('POST', `${base}/orders/${path}/cancel`, { token: bob });
      if (c.status !== 404) ok = false;
      seen.push(c.status);
    }
    const after2 = orderState(oR);
    rec(`A4${sfx}`, `B tries A's id with other casing/padding: ${variants.length} variants, GET + cancel (${where})`, 'all 404, unchanged',
      `${[...new Set(seen)].join('/')}, ${after2 === before ? 'unchanged' : 'CHANGED'}`, ok && after2 === before);
  }
  // control: A reads its own order; support may read any order (contract)
  let r = await http('GET', `${GW}/orders/${oR}`, { token: alice });
  rec('A0', "control: A reads its own order; support reads A's order", '200, 200', `${r.status}, ${(await http('GET', `${GW}/orders/${oR}`, { token: sam })).status}`,
    r.status === 200 && (await http('GET', `${GW}/orders/${oR}`, { token: sam })).status === 200);

  // A5: B reuses A's Idempotency-Key with A's exact payload
  r = await http('POST', `${GW}/orders`, { token: bob, headers: { 'Idempotency-Key': S.keyA }, body: { items: [{ sku: S.sku, quantity: 1, unitPriceMinor: 1000 }], currency: 'EGP' } });
  const idemRows = sql(env, `SELECT customer_id FROM orders.idempotency WHERE idem_key = '${S.keyA}' ORDER BY customer_id;`).map((x) => x[0]);
  rec('A5', "B reuses A's Idempotency-Key (same payload)", "201 with B's own new order", `${r.status} owner=${r.json?.customerId === USERS.bob ? 'B' : r.json?.customerId === USERS.alice ? 'A' : '?'}`,
    r.status === 201 && r.json.orderId !== oR && r.json.customerId === USERS.bob && idemRows.length === 2 && orderState(oR) === before,
    `idempotency rows for the key: ${idemRows.length} (one per customer); A's order unchanged`);
  S.oB2 = r.json?.orderId;
  const bobOrders1 = ordersOf(USERS.bob);

  // A6: B lists admin data
  const a6 = [await http('GET', `${GW}/admin/exceptions`, { token: bob }), await http('GET', `${ORCH}/admin/exceptions`, { token: bob }),
    await http('GET', `${GW}/orders`, { token: bob })];
  rec('A6', 'customer B lists admin data (gateway, direct) and tries a list-all route', '403, 403, 404', a6.map((x) => x.status).join(', '),
    a6[0].status === 403 && a6[1].status === 403 && a6[2].status === 404 && !a6.some((x) => leaksOrder(x, oR, 'items')));

  // ---------------- B. Role escalation and token forgery ------------------------------------------
  const roleCases = [
    ['B1a', 'customer POST /admin/orders/{id}/reconcile', 'POST', `/admin/orders/${oR}/reconcile`, bob, 403],
    ['B1b', 'support POST /admin/orders/{id}/reconcile', 'POST', `/admin/orders/${oR}/reconcile`, sam, 403],
    ['B1c', 'customer GET /admin/exceptions', 'GET', '/admin/exceptions', alice, 403],
    ['B1d', 'support GET /admin/exceptions (allowed)', 'GET', '/admin/exceptions', sam, 200],
    ['B1e', 'support POST /orders', 'POST', '/orders', sam, 403],
    ['B1f', "support POST /orders/{id}/cancel", 'POST', `/orders/${oR}/cancel`, sam, 403],
    ['B1g', 'ops_admin GET /admin/exceptions (allowed)', 'GET', '/admin/exceptions', olga, 200],
    ['B1h', 'ops_admin reconcile reaches the handler (control: 409, order not waiting on a payment)', 'POST', `/admin/orders/${oR}/reconcile`, olga, 409],
  ];
  for (const [base, sfx] of [[GW, ''], [ORCH, 'd']]) {
    for (const [id, title, m, p, tok, want] of roleCases) {
      const opts = { token: tok };
      if (p === '/orders') { opts.headers = { 'Idempotency-Key': `sec-${randomUUID()}` }; opts.body = { items: [{ sku: S.sku, quantity: 1, unitPriceMinor: 1000 }], currency: 'EGP' }; }
      const x = await http(m, `${base}${p}`, opts);
      rec(`${id}${sfx}`, `${title} (${base === GW ? 'gateway' : 'orchestrator direct'})`, want, x.status, x.status === want);
    }
  }
  rec('B1x', 'role checks changed nothing', "A's order unchanged; support created no order", orderState(oR) === before ? 'unchanged' : 'CHANGED',
    orderState(oR) === before && ordersOf(USERS.sam) === 0);

  // forged tokens: each would be bob's valid token if the check were missing
  const { priv, pubPem } = devKeys();
  const other = generateKeyPairSync('rsa', { modulusLength: 2048 }).privateKey;
  const now = Math.floor(Date.now() / 1000);
  const claims = { sub: USERS.bob, role: 'customer', iss: ISS, aud: AUD, iat: now, exp: now + 600 };
  const H = { alg: 'RS256', typ: 'JWT' };
  const [bh, , bs] = bob.split('.');
  const edited = `${bh}.${Buffer.from(JSON.stringify({ ...JSON.parse(Buffer.from(bob.split('.')[1], 'base64url')), role: 'ops_admin' })).toString('base64url')}.${bs}`;
  const { sub: _omit, ...noSub } = claims;
  const forged = [
    ['B2a', 'payload role edited to ops_admin, old signature', edited, '/admin/exceptions'],
    ['B2b', 'signed with a different RSA key', rs256(H, claims, other)],
    ['B2c', 'alg none, no signature', unsigned({ alg: 'none', typ: 'JWT' }, claims)],
    ['B2d', 'HS256 signed with the public key as the secret', hs256({ alg: 'HS256', typ: 'JWT' }, claims, pubPem)],
    ['B2e', 'expired (exp 120 s ago, past the 30 s leeway)', rs256(H, { ...claims, iat: now - 1020, exp: now - 120 }, priv)],
    ['B2f', 'wrong iss', rs256(H, { ...claims, iss: 'evil-issuer' }, priv)],
    ['B2g', 'wrong aud', rs256(H, { ...claims, aud: 'other-api' }, priv)],
    ['B2h', 'missing sub', rs256(H, noSub, priv)],
    ['B2i', 'sub not a UUID', rs256(H, { ...claims, sub: 'bob' }, priv)],
    ['B2j', 'unknown role "superadmin"', rs256(H, { ...claims, role: 'superadmin' }, priv)],
    ['B2k', 'header alg "rs256" (lowercase), otherwise valid signature', rs256({ alg: 'rs256', typ: 'JWT' }, claims, priv)],
  ];
  const control = rs256(H, claims, priv);
  const bodies401 = { [GW]: new Set(), [ORCH]: new Set() };
  for (const [base, sfx] of [[GW, ''], [ORCH, 'd']]) {
    const c = await http('GET', `${base}/orders/${oB}`, { token: control });
    rec(`B2${sfx}0`, `control: a correctly signed token with the same claims works (${base === GW ? 'gateway' : 'direct'})`, 200, c.status, c.status === 200);
    for (const [id, title, tok, path] of forged) {
      const x = await http('GET', `${base}${path ?? `/orders/${oB}`}`, { token: tok });
      if (x.json) bodies401[base].add(`${x.json.error}|${x.json.message}`);
      rec(`${id}${sfx}`, `${title} (${base === GW ? 'gateway' : 'direct'})`, 401, x.status, x.status === 401 && !leaksOrder(x, oB));
    }
    // token transport: a VALID token in the wrong place is ignored
    const transports = [
      ['B3a', 'valid token in a cookie', { cookie: `token=${bob}; access_token=${bob}; Authorization=Bearer%20${bob}` }, ''],
      ['B3b', 'valid token in the query string', {}, `?access_token=${bob}&token=${bob}`],
      ['B3c', 'valid token with scheme "Token"', { authorization: `Token ${bob}` }, ''],
      ['B3d', 'valid token with no scheme', { authorization: bob }, ''],
      ['B3e', 'valid token with scheme "Basic"', { authorization: `Basic ${bob}` }, ''],
    ];
    for (const [id, title, headers, q] of transports) {
      const x = await http('GET', `${base}/orders/${oB}${q}`, { headers, tag: `${id}${sfx} transport` });
      if (x.json) bodies401[base].add(`${x.json.error}|${x.json.message}`);
      rec(`${id}${sfx}`, `${title} (${base === GW ? 'gateway' : 'direct'})`, 401, x.status, x.status === 401);
    }
    const garbage = await http('GET', `${base}/orders/${oB}`, { token: 'not.a.jwt' });
    const none = await http('GET', `${base}/orders/${oB}`);
    for (const x of [garbage, none]) if (x.json) bodies401[base].add(`${x.json.error}|${x.json.message}`);
  }

  // ---------------- C. Mass assignment and injection ----------------------------------------------
  for (const [base, sfx] of [[GW, ''], [ORCH, 'd']]) {
    const extras = { customerId: USERS.alice, status: 'CONFIRMED', totalMinor: 1, role: 'ops_admin' };
    const seenC = [];
    let allOk = true;
    for (const [k, v] of Object.entries(extras)) {
      const x = await http('POST', `${base}/orders`, { token: bob, headers: { 'Idempotency-Key': `sec-${randomUUID()}` },
        body: { items: [{ sku: S.sku, quantity: 1, unitPriceMinor: 1000 }], currency: 'EGP', [k]: v } });
      seenC.push(`${k}:${x.status}`);
      if (x.status !== 400 || x.json?.error !== 'VALIDATION_FAILED') allOk = false;
    }
    const nested = await http('POST', `${base}/orders`, { token: bob, headers: { 'Idempotency-Key': `sec-${randomUUID()}` },
      body: { items: [{ sku: S.sku, quantity: 1, unitPriceMinor: 1000, totalMinor: 1 }], currency: 'EGP' } });
    seenC.push(`items[].totalMinor:${nested.status}`);
    if (nested.status !== 400) allOk = false;
    rec(`C1${sfx}`, `mass assignment: customerId/status/totalMinor/role in the body (${base === GW ? 'gateway' : 'direct'})`, 'all 400, no order',
      seenC.join(' '), allOk && ordersOf(USERS.bob) === bobOrders1, `bob's orders ${bobOrders1} -> ${ordersOf(USERS.bob)}`);

    const skus = [`SKU' OR '1'='1`, `A'; DROP TABLE orders;--`, `SKU-1") OR 1=1 --`, 'SKU-$(whoami)', 'SKU-\u0000-NUL'];
    const st = [];
    let okSku = true;
    for (const sku of skus) {
      const x = await http('POST', `${base}/orders`, { token: bob, headers: { 'Idempotency-Key': `sec-${randomUUID()}` }, body: { items: [{ sku, quantity: 1, unitPriceMinor: 1000 }], currency: 'EGP' } });
      st.push(x.status);
      if (x.status !== 400) okSku = false;
    }
    const ids = [`' OR '1'='1`, `1;DROP TABLE orders`, `${oR}' OR '1'='1`, `%27%20OR%201%3D1--`, '..%2f..%2fadmin%2fexceptions'];
    for (const id of ids) {
      const x = await http('GET', `${base}/orders/${id.includes('%') ? id : encodeURIComponent(id)}`, { token: bob });
      st.push(x.status);
      if (x.status !== 404) okSku = false;
    }
    const idk = await http('POST', `${base}/orders`, { token: bob, headers: { 'Idempotency-Key': `' OR 1=1--` }, body: { items: [{ sku: S.sku, quantity: 1, unitPriceMinor: 1000 }], currency: 'EGP' } });
    st.push(idk.status);
    if (idk.status !== 400) okSku = false;
    rec(`C2${sfx}`, `SQL meta-characters in sku (5), path ids (5), Idempotency-Key (${base === GW ? 'gateway' : 'direct'})`, '400/404, never 500',
      [...new Set(st)].join('/'), okSku && ordersOf(USERS.bob) === bobOrders1);

    // C3 oversized bodies, then the service still answers
    const big = JSON.stringify({ items: [{ sku: S.sku, quantity: 1, unitPriceMinor: 1000 }], currency: 'EGP', pad: 'x'.repeat(70 * 1024) });
    const huge = JSON.stringify({ items: [{ sku: S.sku, quantity: 1, unitPriceMinor: 1000 }], currency: 'EGP', pad: 'x'.repeat(5 * 1024 * 1024) });
    const x1 = await http('POST', `${base}/orders`, { token: bob, headers: { 'Idempotency-Key': `sec-${randomUUID()}` }, rawBody: big });
    const x2 = await http('POST', `${base}/orders`, { token: bob, headers: { 'Idempotency-Key': `sec-${randomUUID()}` }, rawBody: huge });
    const alive = await http('GET', `${base}/orders/${oB}`, { token: bob });
    rec(`C3${sfx}`, `oversized body 70 KiB and 5 MiB (${base === GW ? 'gateway' : 'direct'})`, '413 or 400, then 200',
      `${x1.status}, ${x2.status}, then ${alive.status}`, [400, 413].includes(x1.status) && [400, 413].includes(x2.status) && alive.status === 200);

    // C4 invalid UTF-8 / JSON
    const bads = [
      Buffer.from([0x7b, 0x22, 0x69, 0x74, 0x65, 0x6d, 0x73, 0x22, 0x3a, 0xff, 0xfe, 0x7d]),
      Buffer.concat([Buffer.from('{"items":[{"sku":"'), Buffer.from([0xc3, 0x28]), Buffer.from('","quantity":1,"unitPriceMinor":1000}],"currency":"EGP"}')]),
      '{"items":', '[]', 'null', '{"items":[{"sku":"A","quantity":1e400,"unitPriceMinor":1}],"currency":"EGP"}', '{"__proto__":{"admin":true},"items":[],"currency":"EGP"}',
    ];
    const st4 = [];
    let ok4 = true;
    for (const b of bads) {
      const x = await http('POST', `${base}/orders`, { token: bob, headers: { 'Idempotency-Key': `sec-${randomUUID()}` }, rawBody: b });
      st4.push(x.status);
      if (x.status !== 400) ok4 = false;
    }
    rec(`C4${sfx}`, `invalid UTF-8, truncated JSON, non-object JSON, number overflow, __proto__ (${base === GW ? 'gateway' : 'direct'})`, 'all 400',
      st4.join(','), ok4 && ordersOf(USERS.bob) === bobOrders1);
  }

  // C5 header injection: client correlation id ignored; CR/LF never reach logs
  const clientCorr = randomUUID();
  const marker = `INJECTED-${randomUUID().slice(0, 8)}`;
  let x = await http('GET', `${GW}/orders/${oB}`, { token: bob, headers: { 'X-Correlation-Id': clientCorr } });
  const gwCorr = x.headers.get('x-correlation-id');
  rec('C5a', 'client-supplied X-Correlation-Id (a valid UUID) is replaced by the gateway', 'response id != client id', gwCorr === clientCorr ? 'same' : 'different',
    x.status === 200 && gwCorr && gwCorr !== clientCorr);
  const injections = [
    ['C5b', 'CR inside X-Correlation-Id', `X-Correlation-Id: ${randomUUID()}\r${marker}-cr`],
    ['C5c', 'LF inside X-Correlation-Id (new fake log line)', `X-Correlation-Id: abc\n{"level":"error","msg":"${marker}-lf"}`],
    ['C5d', 'obs-fold continuation in X-Correlation-Id', `X-Correlation-Id: abc\r\n ${marker}-fold`],
    ['C5e', 'CR LF inside Idempotency-Key', `Idempotency-Key: key1\r\nX-Injected: ${marker}-idem`],
    ['C5f', 'JSON-breaking quotes in X-Correlation-Id', `X-Correlation-Id: ","level":"fatal","msg":"${marker}-quote`],
  ];
  for (const [base, port, sfx] of [[GW, 3000, ''], [ORCH, 8080, 'd']]) {
    for (const [id, title, hdr] of injections) {
      const res = await raw(port, `POST /orders HTTP/1.1\r\nHost: 127.0.0.1:${port}\r\nAuthorization: Bearer ${bob}\r\nContent-Type: application/json\r\n${hdr}`,
        JSON.stringify({ items: [{ sku: S.sku, quantity: 1, unitPriceMinor: 1000 }], currency: 'EGP' }));
      const echoed = /x-injected|INJECTED/i.test(res.text.split('\r\n\r\n')[0]);
      // 400 = the HTTP parser refused it; 400 IDEMPOTENCY_KEY_MISSING / 201 with the injected
      // header split off are acceptable only if nothing reaches the logs (checked below).
      rec(`${id}${sfx}`, `${title} (${base === GW ? 'gateway' : 'direct'})`, 'rejected or neutralised, not echoed', res.status,
        res.status !== 0 && res.status < 500 && !echoed);
    }
  }
  await sleep(1500);
  const logHits = [];
  for (const f of ['gateway.log', 'orchestrator.log', 'gateway.err.log', 'orchestrator.err.log']) {
    const p = join(ROOT, '.run', 'logs', f);
    if (!existsSync(p)) continue;
    const t = readFileSync(p, 'utf8');
    if (t.includes(marker)) logHits.push(`${f}:marker`);
    if (t.includes(clientCorr)) logHits.push(`${f}:clientCorrelationId`);
  }
  rec('C5g', 'injected markers and the client correlation id appear in no gateway/orchestrator log line', '0 hits', logHits.length ? logHits.join(',') : '0 hits', logHits.length === 0);
  // orders created by the injection probes (a split-off header leaves a valid request) belong to bob only
  S.bobOrdersAfterC = ordersOf(USERS.bob);

  // ---------------- E4 / E5 in this phase ----------------------------------------------------------
  for (const [base, sfx] of [[GW, ''], [ORCH, 'd']]) {
    const N = 400;
    const statuses = {};
    let i = 0;
    const worker = async () => {
      while (i < N) {
        const k = i++;
        const tok = k % 4 === 0 ? 'x'.repeat(9000) : k % 4 === 1 ? `${randomUUID()}.${randomUUID()}.${randomUUID()}` : k % 4 === 2 ? unsigned({ alg: 'none' }, claims) : rs256(H, claims, other);
        const y = await http('GET', `${base}/orders/${oB}`, { token: tok, tag: `E4${sfx} burst` });
        statuses[y.status] = (statuses[y.status] ?? 0) + 1;
      }
    };
    const t0 = Date.now();
    await Promise.all(Array.from({ length: 25 }, worker));
    const ms = Date.now() - t0;
    errorResponses.splice(0, errorResponses.length, ...errorResponses.filter((e) => !e.tag.endsWith('burst')).concat(errorResponses.filter((e) => e.tag.endsWith('burst')).slice(0, 5)));
    const okAfter = await http('GET', `${base}/orders/${oB}`, { token: bob });
    const alivePids = ['gateway', 'orchestrator'].map((n) => pidAlive(n));
    rec(`E4${sfx}`, `burst of ${N} invalid tokens, 25 concurrent (${base === GW ? 'gateway' : 'direct'})`, 'all 401, service alive, valid call 200',
      `${JSON.stringify(statuses)} in ${ms} ms, then ${okAfter.status}`, statuses['401'] === N && okAfter.status === 200 && alivePids.every(Boolean));
  }

  // E5 login timing: wrong password for a real user vs an unknown user (Task 07 idea)
  const N5 = 30;
  const tReal = [];
  const tUnknown = [];
  for (let k = 0; k < N5 * 2; k++) {
    const real = k % 2 === 0;
    const t0 = process.hrtime.bigint();
    const y = await http('POST', `${GW}/auth/login`, { body: { username: real ? 'alice' : `nobody-${randomUUID().slice(0, 8)}`, password: 'wrong-password-123' }, tag: 'E5 login timing' });
    const ms = Number(process.hrtime.bigint() - t0) / 1e6;
    if (y.status !== 401) throw new Error(`E5: login answered ${y.status}`);
    (real ? tReal : tUnknown).push(ms);
  }
  errorResponses.splice(0, errorResponses.length, ...errorResponses.filter((e) => e.tag !== 'E5 login timing').concat(errorResponses.filter((e) => e.tag === 'E5 login timing').slice(0, 2)));
  const stat = (a) => { const s = [...a].sort((p, q) => p - q); const q = (f) => s[Math.min(s.length - 1, Math.floor(f * s.length))]; return { n: s.length, min: s[0], p50: q(0.5), p90: q(0.9), max: s[s.length - 1], mean: s.reduce((p, q2) => p + q2, 0) / s.length }; };
  const sr = stat(tReal);
  const su = stat(tUnknown);
  const diff = Math.abs(sr.p50 - su.p50) / Math.max(sr.p50, su.p50);
  const round = (o) => Object.fromEntries(Object.entries(o).map(([k, v]) => [k, Math.round(v * 10) / 10]));
  rec('E5', `login timing, ${N5} wrong-password vs ${N5} unknown-user attempts (interleaved)`, 'medians within 25% of each other, same 401 body',
    `p50 ${sr.p50.toFixed(1)} vs ${su.p50.toFixed(1)} ms (diff ${(diff * 100).toFixed(1)}%)`, diff < 0.25);
  const timing = { wrongPassword: round(sr), unknownUser: round(su), medianDiffPct: Math.round(diff * 1000) / 10 };

  // ---------------- F2 / F3 (bodies of 404 and 401) -------------------------------------------------
  const nf1 = await http('GET', `${GW}/orders/${oR}`, { token: bob });
  const nf2 = await http('GET', `${GW}/orders/${randomUUID()}`, { token: bob });
  const nf3 = await http('GET', `${ORCH}/orders/${oR}`, { token: bob });
  const nf4 = await http('GET', `${ORCH}/orders/${randomUUID()}`, { token: bob });
  const shape = (y) => `${y.status}|${y.json?.error}|${y.json?.message}`;
  rec('F2', "another customer's order and a non-existent order look the same (gateway; direct)", 'identical 404 bodies (except correlationId)',
    `${shape(nf1) === shape(nf2) ? 'identical' : 'DIFFERENT'}; ${shape(nf3) === shape(nf4) ? 'identical' : 'DIFFERENT'}`, shape(nf1) === shape(nf2) && shape(nf3) === shape(nf4) && nf1.status === 404);
  rec('F3', 'every kind of bad or missing token gives the same 401 body (gateway)', '1 distinct body', `${bodies401[GW].size} distinct`, bodies401[GW].size === 1, [...bodies401[GW]].join(' || '));
  rec('F3d', 'every kind of bad or missing token gives the same 401 body (orchestrator direct)', '1 distinct body', `${bodies401[ORCH].size} distinct`, bodies401[ORCH].size === 1, [...bodies401[ORCH]].join(' || '));

  // A's own cancel works (positive control for A3)
  r = await http('POST', `${GW}/orders/${oC}/cancel`, { token: alice });
  rec('A3c', "control: A cancels its own STOCK_RESERVED order", 200, r.status, r.status === 200);
  writeFileSync(STATE_FILE, JSON.stringify(S));
  save({ timing });
}

function pidAlive(name) {
  const f = join(ROOT, '.run', `${name}.pid`);
  if (!existsSync(f)) return false;
  try { process.kill(Number(readFileSync(f, 'utf8').trim()), 0); return true; } catch { return false; }
}

// ================================================================================================
async function phasePayments() {
  const S = JSON.parse(readFileSync(STATE_FILE, 'utf8'));
  const alice = await login('alice');
  const secret = env.PAYMENT_CALLBACK_SECRET;
  const svc = env.PAYMENT_SERVICE_TOKEN;
  // a DELAYED_SUCCESS order (total ends in 91): its real callback is delivered and applied
  const oD = (await newOrder(alice, S.sku, 1, 1091)).orderId;
  const done = await waitFor(60, () => statusOf(oD) === 'CONFIRMED' && Number(sql1(env, `SELECT count(*) FROM orders.callback_inbox WHERE order_id = '${oD}';`)) === 1);
  if (!done) throw new Error('payments: the DELAYED_SUCCESS order was not confirmed by its callback');
  const [pev, attemptId] = sql(env, `SELECT provider_event_id, attempt_id FROM orders.callback_inbox WHERE order_id = '${oD}';`)[0];
  const snap = () => `${orderState(oD)}|${sql1(env, `SELECT count(*) FROM orders.callback_inbox WHERE order_id = '${oD}'`)}|${sql1(env, `SELECT coalesce(alert,'-') FROM orders.payment_attempts WHERE order_id = '${oD}'`)}`;
  const before = snap();
  const body = (id, status) => JSON.stringify({ providerEventId: id, attemptId, orderId: oD, status, occurredAt: new Date().toISOString() });
  const nowS = () => Math.floor(Date.now() / 1000);
  const post = (base, b, headers) => http('POST', `${base}/internal/payment-callbacks`, { rawBody: b, headers });

  const fresh = randomUUID();
  const cases = [];
  let y = await post(ORCH, body(fresh, 'FAILED'), {});
  cases.push(['D1a', 'callback without signature headers', 401, y]);
  let ts = String(nowS());
  y = await post(ORCH, body(fresh, 'FAILED'), { 'X-OF-Timestamp': ts, 'X-OF-Signature': signCallback('wrong-secret-0123456789-0123456789-xx', ts, body(fresh, 'FAILED')) });
  cases.push(['D1b', 'callback signed with a wrong secret (forged)', 401, y]);
  ts = String(nowS() - 360);
  const sb = body(fresh, 'FAILED');
  y = await post(ORCH, sb, { 'X-OF-Timestamp': ts, 'X-OF-Signature': signCallback(secret, ts, sb) });
  cases.push(['D1c', 'callback correctly signed but 6 minutes old (stale)', 401, y]);
  ts = String(nowS() + 360);
  y = await post(ORCH, sb, { 'X-OF-Timestamp': ts, 'X-OF-Signature': signCallback(secret, ts, sb) });
  cases.push(['D1d', 'callback correctly signed, timestamp 6 minutes in the future', 401, y]);
  ts = String(nowS());
  const tampered = body(fresh, 'FAILED');
  y = await post(ORCH, tampered.replace('FAILED', 'CONFIRMED'), { 'X-OF-Timestamp': ts, 'X-OF-Signature': signCallback(secret, ts, tampered) });
  cases.push(['D1e', 'signature valid for another body (status flipped after signing)', 401, y]);
  for (const [id, title, want, res] of cases) rec(id, title, `${want}, nothing stored`, res.status, res.status === want && snap() === before);
  const noneStored = Number(sql1(env, `SELECT count(*) FROM orders.callback_inbox WHERE provider_event_id = '${fresh}';`));
  rec('D1f', 'none of the rejected callbacks reached the inbox', '0 inbox rows', noneStored, noneStored === 0);

  ts = String(nowS());
  const dup = body(pev, 'CONFIRMED');
  y = await post(ORCH, dup, { 'X-OF-Timestamp': ts, 'X-OF-Signature': signCallback(secret, ts, dup) });
  const confirmed = Number(sql1(env, `SELECT count(*) FROM orders.outbox WHERE msg_key = '${oD}' AND event_type = 'OrderConfirmed';`));
  rec('D1g', 'duplicate of the delivered callback (same providerEventId, re-signed)', '200 DUPLICATE, no second effect',
    `${y.status} ${y.json?.result}`, y.status === 200 && y.json?.result === 'DUPLICATE' && snap() === before && confirmed === 1, `OrderConfirmed events: ${confirmed}`);

  const viaGw = randomUUID();
  ts = String(nowS());
  const gb = body(viaGw, 'FAILED');
  y = await post(GW, gb, { 'X-OF-Timestamp': ts, 'X-OF-Signature': signCallback(secret, ts, gb) });
  const gwStored = Number(sql1(env, `SELECT count(*) FROM orders.callback_inbox WHERE provider_event_id = '${viaGw}';`));
  rec('D1h', 'a correctly signed callback sent to the PUBLIC gateway', '404, not forwarded', `${y.status}, inbox rows ${gwStored}`, y.status === 404 && gwStored === 0 && snap() === before);

  // adapter: every route needs the service token, GET included
  const routes = [['POST', '/payments'], ['GET', `/payments/${attemptId}`], ['PUT', `/admin/scenarios/${oD}`], ['DELETE', `/admin/scenarios/${oD}`],
    ['GET', `/admin/callbacks?attemptId=${attemptId}`], ['POST', `/admin/callbacks/${pev}/send`], ['GET', `/admin/charges?attemptId=${attemptId}`], ['GET', '/no-such-route']];
  for (const [label, hdrs] of [['D2a', {}], ['D2b', { 'X-Service-Token': 'wrong-token-0123456789' }], ['D2c', { 'X-Service-Token': `${svc}x` }], ['D2d', { 'X-Service-Token': svc.slice(0, -1) }]]) {
    const st = [];
    for (const [m, p] of routes) {
      const res = await http(m, `${PAY}${p}`, { headers: hdrs, rawBody: m === 'GET' || m === 'DELETE' ? undefined : '{}' });
      st.push(res.status);
    }
    const what = { D2a: 'no service token', D2b: 'wrong service token', D2c: 'token with one extra char', D2d: 'token missing its last char' }[label];
    rec(label, `adapter, ${what}, ${routes.length} routes incl. GET`, 'all 401', [...new Set(st)].join('/'), st.every((s) => s === 401));
  }
  const adminRoutes = routes.slice(2, 7);
  const st404 = [];
  for (const [m, p] of adminRoutes) st404.push((await http(m, `${PAY}${p}`, { headers: { 'X-Service-Token': svc }, rawBody: m === 'GET' || m === 'DELETE' ? undefined : '{"scenario":"SUCCESS","mode":"duplicate"}' })).status);
  rec('D3', 'adapter admin/test API with PAYMENT_ENABLE_TEST_API off, correct token', 'all 404', [...new Set(st404)].join('/'), st404.every((s) => s === 404));

  const badAttempt = randomUUID();
  const badUrls = ['http://evil.example:9/hook', 'http://169.254.169.254/latest/meta-data', 'http://127.0.0.1:8080.evil.example/x', 'file:///etc/passwd', 'http://user:pw@127.0.0.1:8080/internal/payment-callbacks'];
  const stCb = [];
  for (const u of badUrls) {
    const res = await http('POST', `${PAY}/payments`, { headers: { 'X-Service-Token': svc }, body: { attemptId: badAttempt, orderId: randomUUID(), amountMinor: 1000, currency: 'EGP', callbackUrl: u } });
    stCb.push(res.status);
  }
  const created = (await http('GET', `${PAY}/payments/${badAttempt}`, { headers: { 'X-Service-Token': svc } })).status;
  rec('D4', `adapter POST /payments with a callbackUrl outside the allowed origins (${badUrls.length} URLs)`, 'all 400, nothing created',
    `${stCb.join(',')}; GET -> ${created}`, stCb.every((s) => s === 400) && created === 404);
  save();
}

// ================================================================================================
async function phaseDown() {
  const S = JSON.parse(readFileSync(STATE_FILE, 'utf8'));
  const alice = await login('alice');
  const g = await http('GET', `${GW}/orders/${S.oR}`, { token: alice });
  const p = await http('POST', `${GW}/orders`, { token: alice, headers: { 'Idempotency-Key': `sec-${randomUUID()}` }, body: { items: [{ sku: S.sku, quantity: 1, unitPriceMinor: 1000 }], currency: 'EGP' } });
  const ok = (y) => y.status === 503 && y.json?.error === 'UPSTREAM_UNAVAILABLE' && Object.keys(y.json).sort().join(',') === 'correlationId,error,message';
  rec('F4', 'Orchestrator down: GET and POST through the gateway', '503 UPSTREAM_UNAVAILABLE, contract body only',
    `${g.status} ${g.json?.error}, ${p.status} ${p.json?.error}`, ok(g) && ok(p), `message: "${g.json?.message}"`);
  save();
}

// ================================================================================================
async function phaseLimits() {
  const S = JSON.parse(readFileSync(STATE_FILE, 'utf8'));
  const bob = await login('bob');
  // E1: per-user bucket (default burst 30, 5/s): 45 calls as fast as possible
  const st = [];
  let retryAfter = null;
  await Promise.all(Array.from({ length: 45 }, async () => {
    const y = await http('GET', `${GW}/orders/${S.oB}`, { token: bob, tag: 'E1 user burst' });
    st.push(y.status);
    if (y.status === 429) retryAfter = y.headers.get('retry-after');
  }));
  const c = (s) => st.filter((v) => v === s).length;
  rec('E1', 'per-user limit: 45 concurrent GETs by one customer (default burst 30, 5/s)', '429 with Retry-After after the burst',
    `200 x${c(200)}, 429 x${c(429)}, Retry-After ${retryAfter}`, c(429) > 0 && c(200) >= 25 && c(200) <= 35 && Number(retryAfter) >= 1);
  errorResponses.splice(0, errorResponses.length, ...errorResponses.filter((e) => e.tag !== 'E1 user burst').concat(errorResponses.filter((e) => e.tag === 'E1 user burst').slice(0, 2)));

  // E2: per-IP login bucket (default burst 10, then 1 per 5 s). Our own login above used one token.
  const ls = [];
  let ra = null;
  for (let k = 0; k < 14; k++) {
    const y = await http('POST', `${GW}/auth/login`, { body: { username: 'alice', password: 'wrong-password-123' }, tag: 'E2 login burst' });
    ls.push(y.status);
    if (y.status === 429) ra = y.headers.get('retry-after');
  }
  const first429 = ls.indexOf(429);
  rec('E2', 'per-IP login limit: 14 failed logins in a row', '401 until the bucket is empty, then 429 + Retry-After',
    `${ls.join(',')} (Retry-After ${ra})`, first429 > 0 && ls.slice(first429).every((s) => s === 429) && Number(ra) >= 1);
  errorResponses.splice(0, errorResponses.length, ...errorResponses.filter((e) => e.tag !== 'E2 login burst').concat(errorResponses.filter((e) => e.tag === 'E2 login burst').slice(0, 2)));

  // E3: spoofed client-IP headers do not give a fresh bucket
  const spoof = [];
  for (const h of [{ 'X-Forwarded-For': '203.0.113.7' }, { 'X-Forwarded-For': `198.51.100.${Math.floor(Math.random() * 250)}, 10.0.0.1` },
    { 'X-Real-IP': '203.0.113.9' }, { Forwarded: 'for=203.0.113.10' }, { 'X-Client-IP': '203.0.113.11' }]) {
    spoof.push((await http('POST', `${GW}/auth/login`, { headers: h, body: { username: 'alice', password: env.IDENTITY_SEED_PASSWORD_ALICE }, tag: 'E3 spoof' })).status);
  }
  rec('E3', 'login with X-Forwarded-For / X-Real-IP / Forwarded / X-Client-IP spoofing while limited (correct password)', 'all 429',
    spoof.join(','), spoof.every((s) => s === 429));
  save();
}

const phases = { main: phaseMain, payments: phasePayments, down: phaseDown, limits: phaseLimits };
if (!phases[PHASE]) { console.error(`unknown --phase ${PHASE}`); process.exit(2); }
// exitCode, not process.exit(): exiting while fetch's keep-alive sockets are still closing
// trips a libuv assertion on Windows (seen in the first run). The process ends by itself once
// the idle sockets time out.
phases[PHASE]().then(() => {
  const failed = results.filter((x) => x.result !== 'PASS').length;
  console.log(`\nphase ${PHASE}: ${results.length - failed} PASS, ${failed} FAIL`);
  process.exitCode = failed ? 1 : 0;
}).catch((err) => {
  console.error(`phase ${PHASE} aborted: ${err.message}`);
  save({ aborted: err.message });
  process.exitCode = 2;
});
