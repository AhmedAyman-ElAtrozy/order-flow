// Task 29: the OrderFlow load shape (k6). Run by scripts/perf.ps1; do not tune per run.
//
//   setup()   logs in all load-test users ONCE (login cost is not in the steady state). The login
//             limit is per client IP (burst 10, one per 5 s), so setup honours Retry-After.
//   warmup    constant-arrival-rate at RATE for 30 s   (tag phase=warmup, excluded from the stats)
//   steady    constant-arrival-rate at RATE for 120 s  (tag phase=steady, the measured window)
//   login     a small separate login scenario: 1 login every 10 s during the steady window
//   mix       70% POST /orders (unique Idempotency-Key, 1-3 lines), 20% GET /orders/{id} of an
//             order created in this run, 10% GET /orders/{id}/history
//
// Thresholds exist only so the summary export carries per-type sub-metrics; none aborts the run.
// 429s are counted separately from errors (rate_limited_* vs errors_*).
//
// Env: RATE (req/s), GATEWAY (default http://127.0.0.1:3000), USERS (25), LOADTEST_PASSWORD,
//      SKU_PREFIX (this level's SKUs), SKUS (number of SKUs, default 5).
import http from 'k6/http';
import { sleep } from 'k6';
import { Counter } from 'k6/metrics';
import exec from 'k6/execution';

const RATE = Number(__ENV.RATE || 5);
const BASE = __ENV.GATEWAY || 'http://127.0.0.1:3000';
const USERS = Number(__ENV.USERS || 25);
const PASSWORD = __ENV.LOADTEST_PASSWORD;
const SKU_PREFIX = __ENV.SKU_PREFIX;
const SKUS = Number(__ENV.SKUS || 5);
const VUS = Math.max(10, RATE * 4);

const counters = {};
for (const t of ['create', 'get', 'history', 'login']) {
  counters[t] = { ok: new Counter(`ok_${t}`), limited: new Counter(`rate_limited_${t}`), errors: new Counter(`errors_${t}`) };
}

const reporting = { 'http_reqs{phase:steady}': ['count>=0'], 'http_req_failed{phase:steady}': [{ threshold: 'rate<0.01', abortOnFail: false }] };
for (const t of ['create', 'get', 'history', 'login']) {
  reporting[`http_req_duration{phase:steady,type:${t}}`] = [{ threshold: 'p(95)<1000', abortOnFail: false }];
  reporting[`http_reqs{phase:steady,type:${t}}`] = ['count>=0'];
  for (const k of ['ok', 'rate_limited', 'errors']) reporting[`${k}_${t}{phase:steady}`] = ['count>=0'];
}

export const options = {
  setupTimeout: '300s',
  summaryTrendStats: ['min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max', 'avg', 'count'],
  thresholds: reporting,
  scenarios: {
    warmup: { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: '30s', preAllocatedVUs: VUS, maxVUs: VUS * 4, exec: 'traffic', tags: { phase: 'warmup' } },
    steady: { executor: 'constant-arrival-rate', rate: RATE, timeUnit: '1s', duration: '120s', startTime: '30s', preAllocatedVUs: VUS, maxVUs: VUS * 4, exec: 'traffic', tags: { phase: 'steady' } },
    login: { executor: 'constant-arrival-rate', rate: 1, timeUnit: '10s', duration: '120s', startTime: '30s', preAllocatedVUs: 2, maxVUs: 4, exec: 'login', tags: { phase: 'steady' } },
  },
};

function username(i) {
  return `loadtest-${String(i + 1).padStart(2, '0')}`;
}

function doLogin(i, tags) {
  return http.post(`${BASE}/auth/login`, JSON.stringify({ username: username(i), password: PASSWORD }), {
    headers: { 'Content-Type': 'application/json' }, tags,
  });
}

function count(type, res) {
  if (res.status >= 200 && res.status < 300) counters[type].ok.add(1);
  else if (res.status === 429) counters[type].limited.add(1);
  else counters[type].errors.add(1);
}

export function setup() {
  if (!PASSWORD || !SKU_PREFIX) throw new Error('LOADTEST_PASSWORD and SKU_PREFIX are required');
  const tokens = [];
  const loginRetries = { limited: 0 };
  for (let i = 0; i < USERS; i++) {
    for (;;) {
      const r = doLogin(i, { phase: 'setup', type: 'login' });
      if (r.status === 200) { tokens.push(r.json('accessToken')); break; }
      if (r.status !== 429) throw new Error(`setup login ${username(i)}: HTTP ${r.status}`);
      loginRetries.limited++;
      sleep(Number(r.headers['Retry-After'] || 5));
    }
  }
  return { tokens, setupLogin429: loginRetries.limited };
}

const created = []; // per VU: [{u, id}] of orders this VU created in this run

function createOrder(data, u, phase) {
  const lines = 1 + Math.floor(Math.random() * 3);
  const start = Math.floor(Math.random() * SKUS);
  const items = [];
  for (let k = 0; k < lines; k++) items.push({ sku: `${SKU_PREFIX}${((start + k) % SKUS) + 1}`, quantity: 1, unitPriceMinor: 1000 });
  const res = http.post(`${BASE}/orders`, JSON.stringify({ items, currency: 'EGP' }), {
    headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${data.tokens[u]}`, 'Idempotency-Key': crypto.randomUUID() },
    tags: { type: 'create', phase },
  });
  count('create', res);
  const id = res.status === 201 ? res.json('orderId') : null; // contracts/http.md: the 201 body carries orderId
  if (id) created.push({ u, id });
  return res;
}

export function traffic(data) {
  const phase = exec_scenario() === 'warmup' ? 'warmup' : 'steady';
  const u = Math.floor(Math.random() * USERS);
  const r = Math.random();
  if (r < 0.7 || created.length === 0) {
    createOrder(data, u, phase);
    return;
  }
  const o = created[Math.floor(Math.random() * created.length)];
  const type = r < 0.9 ? 'get' : 'history';
  const path = type === 'get' ? `/orders/${o.id}` : `/orders/${o.id}/history`;
  const res = http.get(`${BASE}${path}`, { headers: { Authorization: `Bearer ${data.tokens[o.u]}` }, tags: { type, phase, name: type === 'get' ? '/orders/{id}' : '/orders/{id}/history' } });
  count(type, res);
}

export function login() {
  const res = doLogin(Math.floor(Math.random() * USERS), { type: 'login', phase: 'steady' });
  count('login', res);
}

function exec_scenario() {
  return exec.scenario.name;
}
