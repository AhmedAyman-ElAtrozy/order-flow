'use strict';

// Test helpers. Every test runs against the real compose Postgres as payments_svc and
// the real HTTP server (in-process on port 0, or as a child process for crash and
// restart tests). Without the database password the tests FAIL instead of skipping:
// run them with .\scripts\dev.ps1 test-payment-adapter.

const { randomUUID } = require('node:crypto');
const { spawn } = require('node:child_process');
const path = require('node:path');
const { Pool } = require('pg');
const { start } = require('../src/main');

const TOKEN = 'test-service-token-0123456789';
const CALLBACK = 'http://127.0.0.1:9/internal/payment-callbacks';
const CALLBACK_SECRET = 'adapter-test-callback-secret-0123456789';

function requireTestEnv() {
  if (!process.env.PAYMENTS_DB_PASSWORD) {
    throw new Error('PAYMENTS_DB_PASSWORD is not set: run the tests with .\\scripts\\dev.ps1 test-payment-adapter');
  }
}

function testEnv(extra = {}) {
  requireTestEnv();
  return {
    ...process.env,
    PAYMENT_HTTP_HOST: '127.0.0.1',
    PAYMENT_HTTP_PORT: '0',
    PAYMENT_SERVICE_TOKEN: TOKEN,
    PAYMENT_CALLBACK_SECRET: CALLBACK_SECRET,
    PAYMENT_CALLBACK_RETRY_BASE_MS: '100',
    PAYMENT_CALLBACK_INTERVAL_MS: '50',
    // test receivers listen on 127.0.0.1 with a random port
    PAYMENT_CALLBACK_ALLOWED_ORIGINS: 'http://127.0.0.1:*',
    METRICS_PORT: '0', // many adapters run at once in tests; metrics.test.js turns it on
    PAYMENT_ENABLE_TEST_API: 'true',
    PAYMENT_DELAYED_OUTCOME_MS: '400',
    PAYMENT_TIMEOUT_DELAY_MS: '3500',
    PAYMENT_WORKER_INTERVAL_MS: '100',
    LOG_LEVEL: process.env.LOG_LEVEL || 'warn',
    ...extra,
  };
}

// startAdapter runs the real server in this process. Remember to stop() it.
async function startAdapter(extra = {}) {
  const h = await start(testEnv(extra));
  h.url = `http://127.0.0.1:${h.port}`;
  return h;
}

function newPool() {
  requireTestEnv();
  return new Pool({
    host: process.env.PAYMENTS_DB_HOST || '127.0.0.1',
    port: Number(process.env.PAYMENTS_DB_PORT || 5433),
    database: process.env.PAYMENTS_DB_NAME || 'orderflow',
    user: process.env.PAYMENTS_DB_USER || 'payments_svc',
    password: process.env.PAYMENTS_DB_PASSWORD,
    max: 3,
    application_name: 'payment-adapter-tests',
  });
}

async function call(base, method, p, { body, token = TOKEN, headers = {}, signal } = {}) {
  const h = { ...headers };
  if (token !== null) h['X-Service-Token'] = token;
  if (body !== undefined) h['Content-Type'] = 'application/json';
  const res = await fetch(base + p, {
    method,
    headers: h,
    body: body === undefined ? undefined : typeof body === 'string' ? body : JSON.stringify(body),
    signal,
  });
  const text = await res.text();
  return { status: res.status, body: parseOrNull(text), headers: res.headers };
}

function parseOrNull(text) {
  if (!text) return null;
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

function paymentRequest(over = {}) {
  return {
    attemptId: randomUUID(),
    orderId: randomUUID(),
    amountMinor: 125000,
    currency: 'EGP',
    callbackUrl: CALLBACK,
    ...over,
  };
}

async function counts(pool, attemptId) {
  const r = await pool.query(
    `SELECT (SELECT count(*) FROM payments.payments WHERE attempt_id = $1)::int AS payments,
            (SELECT count(*) FROM payments.charges  WHERE attempt_id = $1)::int AS charges,
            (SELECT status FROM payments.payments WHERE attempt_id = $1) AS status`,
    [attemptId],
  );
  return r.rows[0];
}

async function waitFor(fn, timeoutMs, what) {
  const deadline = Date.now() + timeoutMs;
  let last;
  while (Date.now() < deadline) {
    last = await fn();
    if (last) return last;
    await sleep(100);
  }
  throw new Error(`timed out after ${timeoutMs} ms waiting for ${what}`);
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

// spawnAdapter runs `node src/main.js` as a real child process (for crash and restart
// tests). It resolves once the process logged "listening" and returns its port, its
// collected stdout and the ChildProcess.
function spawnAdapter(extra = {}) {
  const env = testEnv({ LOG_LEVEL: 'info', ...extra });
  const child = spawn(process.execPath, [path.join(__dirname, '..', 'src', 'main.js')], {
    env,
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  const out = { text: '' };
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`adapter did not start: ${out.text}`)), 20000);
    const onData = (d) => {
      out.text += d.toString();
      const m = /"event":"listening"[^\n]*"port":(\d+)/.exec(out.text);
      if (m && !child.port) {
        child.port = Number(m[1]);
        clearTimeout(timer);
        resolve({ child, out, url: `http://127.0.0.1:${child.port}` });
      }
    };
    child.stdout.on('data', onData);
    child.stderr.on('data', (d) => {
      out.text += d.toString();
    });
    child.on('exit', (code) => {
      child.exitCode2 = code;
      if (!child.port) {
        clearTimeout(timer);
        reject(new Error(`adapter exited during startup (${code}): ${out.text}`));
      }
    });
  });
}

module.exports = {
  TOKEN,
  CALLBACK,
  CALLBACK_SECRET,
  startAdapter,
  spawnAdapter,
  newPool,
  call,
  paymentRequest,
  counts,
  waitFor,
  sleep,
  testEnv,
};
