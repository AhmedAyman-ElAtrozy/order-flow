#!/usr/bin/env node
// Task 32: smoke test of the whole Docker stack, THROUGH THE GATEWAY ONLY (the one published port).
//
//   docker compose up -d --wait && node scripts/smoke.mjs [--out smoke.json]
//
// Setup (not the tested path): stock for one SKU is put in with admin SQL through
// `docker compose exec postgres psql`. The stack's Inventory runs its default profile, which has
// no stock endpoint, and the client is fictional: there is no stock-keeping flow.
// Then, over HTTP to 127.0.0.1:GATEWAY_HOST_PORT only:
//   S1  no token -> 401
//   S2  login (synthetic user alice) -> 200 + token
//   S3  POST /orders -> 201 PENDING; poll until CONFIRMED (payment is simulated: amount ending 00 = SUCCESS)
//   S4  same Idempotency-Key, same payload -> the ORIGINAL order (201, same orderId)
//   S5  another customer (bob) reads alice's order -> 404 (never 403, never data)
//   S6  cancel path: a second order is cancelled; 200 -> CANCELLED, or 202 (payment in flight,
//       deferred, rule 13) -> it ends CONFIRMED or CANCELLED, never stuck
//   S7  forged callback through the gateway -> 404 (the callback route is internal only)
//   S8  the same callback sent again (duplicate) -> 404 again, and no order changed
// Exit 1 if any check fails. Prints PASS/FAIL per check; never prints a secret.
import { execFileSync } from 'node:child_process';
import { createHmac, randomUUID } from 'node:crypto';
import { readFileSync, writeFileSync } from 'node:fs';
import { join, resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const env = Object.fromEntries(readFileSync(join(ROOT, '.env'), 'utf8').split(/\r?\n/)
  .map((l) => /^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$/.exec(l)).filter(Boolean).map((m) => [m[1], m[2].trim()]));
const GW = `http://127.0.0.1:${env.GATEWAY_HOST_PORT || '3000'}`;
const SKU = 'SKU-SMOKE-01';
const results = [];
const started = Date.now();
const rec = (id, title, ok, detail) => {
  results.push({ id, title, result: ok ? 'PASS' : 'FAIL', detail });
  console.log(`${ok ? 'PASS' : 'FAIL'} ${id} ${title} [${detail}]`);
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function http(method, path, { token, headers = {}, body, raw } = {}) {
  const h = { ...headers };
  if (token) h.authorization = `Bearer ${token}`;
  if (body !== undefined || raw !== undefined) h['content-type'] = 'application/json';
  for (let attempt = 1; ; attempt++) {
    try {
      const res = await fetch(GW + path, { method, headers: h, body: raw ?? (body === undefined ? undefined : JSON.stringify(body)), redirect: 'manual', signal: AbortSignal.timeout(10000) });
      const text = await res.text();
      let json = null;
      try { json = JSON.parse(text); } catch { /* not JSON */ }
      return { status: res.status, json, text };
    } catch (e) {
      // A pooled socket closed by the server's idle timeout fails before any byte; retry once.
      const code = String(e?.cause?.code ?? '');
      if (attempt === 1 && ['ECONNRESET', 'UND_ERR_SOCKET', 'EPIPE'].includes(code)) continue;
      return { status: 0, json: null, text: `${code} ${e?.message ?? e}` };
    }
  }
}

async function until(seconds, fn) {
  const end = Date.now() + seconds * 1000;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > end) return null;
    await sleep(500);
  }
}

function seedStock() {
  const sql = `INSERT INTO inventory.stock (sku, available) VALUES ('${SKU}', 1000)
               ON CONFLICT (sku) DO UPDATE SET available = 1000, updated_at = now();`;
  execFileSync('docker', ['compose', 'exec', '-T', 'postgres', 'psql', '-q', '-v', 'ON_ERROR_STOP=1',
    '-U', env.POSTGRES_ADMIN_USER, '-d', 'orderflow', '-c', sql], { cwd: ROOT, stdio: ['ignore', 'ignore', 'inherit'] });
}

async function main() {
  seedStock();
  const order = (price) => ({ items: [{ sku: SKU, quantity: 1, unitPriceMinor: price }], currency: 'EGP' });

  const anon = await http('GET', `/orders/${randomUUID()}`);
  rec('S1', 'no token is 401', anon.status === 401, `status ${anon.status}`);

  const login = await http('POST', '/auth/login', { body: { username: 'alice', password: env.IDENTITY_SEED_PASSWORD_ALICE } });
  const alice = login.json?.accessToken;
  rec('S2', 'login alice', login.status === 200 && !!alice, `status ${login.status}`);
  if (!alice) return;

  const key = `smoke-${randomUUID()}`;
  const created = await http('POST', '/orders', { token: alice, headers: { 'Idempotency-Key': key }, body: order(1000) });
  const id = created.json?.orderId;
  rec('S3a', 'create order', created.status === 201 && created.json?.status === 'PENDING', `status ${created.status} ${created.json?.status}`);
  if (!id) return;
  const t0 = Date.now();
  const confirmed = await until(90, async () => { const r = await http('GET', `/orders/${id}`, { token: alice }); return r.json?.status === 'CONFIRMED' ? r : null; });
  rec('S3b', 'order reaches CONFIRMED (simulated payment)', !!confirmed, confirmed ? `CONFIRMED after ${Date.now() - t0} ms` : 'not CONFIRMED within 90 s');

  const replay = await http('POST', '/orders', { token: alice, headers: { 'Idempotency-Key': key }, body: order(1000) });
  rec('S4', 'same Idempotency-Key returns the original order', replay.status === 201 && replay.json?.orderId === id,
    `status ${replay.status}, same orderId ${replay.json?.orderId === id}`);

  const bobLogin = await http('POST', '/auth/login', { body: { username: 'bob', password: env.IDENTITY_SEED_PASSWORD_BOB } });
  const bob = bobLogin.json?.accessToken;
  const foreign = bob ? await http('GET', `/orders/${id}`, { token: bob }) : { status: 0, text: '' };
  rec('S5', "another customer's order is 404 with no data", foreign.status === 404 && !foreign.text.includes(id), `status ${foreign.status}`);

  const c = await http('POST', '/orders', { token: alice, headers: { 'Idempotency-Key': `smoke-${randomUUID()}` }, body: order(1000) });
  const cid = c.json?.orderId;
  const cancel = cid ? await http('POST', `/orders/${cid}/cancel`, { token: alice }) : { status: 0 };
  const final = cid ? await until(90, async () => {
    const r = await http('GET', `/orders/${cid}`, { token: alice });
    return ['CANCELLED', 'CONFIRMED'].includes(r.json?.status) ? r.json.status : null;
  }) : null;
  const okCancel = (cancel.status === 200 && final === 'CANCELLED') || (cancel.status === 202 && (final === 'CANCELLED' || final === 'CONFIRMED'));
  rec('S6', 'cancel path ends in a final state', okCancel, `cancel ${cancel.status}, final ${final}`);

  const cb = JSON.stringify({ providerEventId: randomUUID(), attemptId: randomUUID(), orderId: id, status: 'FAILED' });
  const ts = String(Math.floor(Date.now() / 1000));
  const forgedSig = createHmac('sha256', 'not-the-secret').update(`${ts}.${cb}`).digest('hex');
  const headers = { 'X-OF-Timestamp': ts, 'X-OF-Signature': forgedSig };
  const forged = await http('POST', '/internal/payment-callbacks', { headers, raw: cb });
  rec('S7', 'forged callback through the gateway is 404', forged.status === 404, `status ${forged.status}`);
  const dup = await http('POST', '/internal/payment-callbacks', { headers, raw: cb });
  const after = await http('GET', `/orders/${id}`, { token: alice });
  rec('S8', 'duplicate callback is 404 and changes nothing', dup.status === 404 && after.json?.status === 'CONFIRMED',
    `status ${dup.status}, order still ${after.json?.status}`);
}

main().catch((e) => rec('S0', 'smoke crashed', false, String(e?.message ?? e))).finally(() => {
  const failed = results.filter((r) => r.result === 'FAIL').length;
  const summary = { finishedAt: new Date().toISOString(), durationMs: Date.now() - started, pass: results.length - failed, fail: failed, results };
  const i = process.argv.indexOf('--out');
  if (i > 0) writeFileSync(process.argv[i + 1], JSON.stringify(summary, null, 2));
  console.log(`SMOKE: ${failed ? 'FAIL' : 'PASS'} (${summary.pass} passed, ${failed} failed, ${summary.durationMs} ms)`);
  process.exitCode = failed || results.length < 9 ? 1 : 0; // 9 checks: a crash that skipped some must not pass
});
