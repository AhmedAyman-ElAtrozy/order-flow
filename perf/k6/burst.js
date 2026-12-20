// Task 38: a burst of BURST orders (default 1000) as fast as the gateway accepts them. Run by
// scripts/perf.ps1 -Burst <n>; do not tune per run.
//
//   setup()   logs in all USERS (200) once, honouring Retry-After (as orderflow.js).
//   burst     USERS VUs, one per user, ONE iteration each, no pause: every VU sends exactly
//             BURST / USERS creates (5 with 1000 / 200), and between them reads at the same odds as
//             orderflow.js (70% create, 20% GET /orders/{id}, 10% GET /orders/{id}/history of an
//             order it created). About 7 requests per user, under the per-user burst of 30.
//   Payment scenario SUCCESS, 1-3 lines per order, unique Idempotency-Key: the same as orderflow.js.
//
// Timestamps (epoch ms) as Trends, so the summary export carries min / max:
//   create_sent_at   when each create was sent       (min = the first create of the burst)
//   create_ok_at     when each 2xx create came back  (max = the last order accepted)
//
// Env: BURST, USERS (200), GATEWAY, LOADTEST_PASSWORD, SKU_PREFIX, SKUS (5).
import http from 'k6/http';
import { sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';
import exec from 'k6/execution';

const BURST = Number(__ENV.BURST || 1000);
const BASE = __ENV.GATEWAY || 'http://127.0.0.1:3000';
const USERS = Number(__ENV.USERS || 200);
const PASSWORD = __ENV.LOADTEST_PASSWORD;
const SKU_PREFIX = __ENV.SKU_PREFIX;
const SKUS = Number(__ENV.SKUS || 5);
const PER_USER = BURST / USERS;
if (!Number.isInteger(PER_USER)) throw new Error(`BURST ${BURST} must be a multiple of USERS ${USERS}`);

const counters = {};
for (const t of ['create', 'get', 'history']) {
  counters[t] = { ok: new Counter(`ok_${t}`), limited: new Counter(`rate_limited_${t}`), errors: new Counter(`errors_${t}`) };
}
const sentAt = new Trend('create_sent_at');
const okAt = new Trend('create_ok_at');

const reporting = { 'http_reqs{phase:burst}': ['count>=0'] };
for (const t of ['create', 'get', 'history']) {
  reporting[`http_req_duration{phase:burst,type:${t}}`] = [{ threshold: 'p(95)<100000', abortOnFail: false }];
  reporting[`http_reqs{phase:burst,type:${t}}`] = ['count>=0'];
  for (const k of ['ok', 'rate_limited', 'errors']) reporting[`${k}_${t}{phase:burst}`] = ['count>=0'];
}

export const options = {
  setupTimeout: '300s',
  summaryTrendStats: ['min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max', 'avg', 'count'],
  thresholds: reporting,
  scenarios: {
    burst: { executor: 'per-vu-iterations', vus: USERS, iterations: 1, maxDuration: '10m', exec: 'burst', tags: { phase: 'burst' } },
  },
};

const username = (i) => `loadtest-${String(i + 1).padStart(2, '0')}`;

export function setup() {
  if (!PASSWORD || !SKU_PREFIX) throw new Error('LOADTEST_PASSWORD and SKU_PREFIX are required');
  const tokens = [];
  const loginRetries = { limited: 0 };
  for (let i = 0; i < USERS; i++) {
    for (;;) {
      const r = http.post(`${BASE}/auth/login`, JSON.stringify({ username: username(i), password: PASSWORD }), {
        headers: { 'Content-Type': 'application/json' }, tags: { phase: 'setup', type: 'login' },
      });
      if (r.status === 200) { tokens.push(r.json('accessToken')); break; }
      if (r.status !== 429) throw new Error(`setup login ${username(i)}: HTTP ${r.status}`);
      loginRetries.limited++;
      sleep(Number(r.headers['Retry-After'] || 5));
    }
  }
  return { tokens, setupLogin429: loginRetries.limited };
}

function count(type, res) {
  if (res.status >= 200 && res.status < 300) counters[type].ok.add(1);
  else if (res.status === 429) counters[type].limited.add(1);
  else counters[type].errors.add(1);
}

export function burst(data) {
  const u = exec.vu.idInTest - 1; // one VU per user
  const token = data.tokens[u];
  const mine = [];
  let creates = 0;
  while (creates < PER_USER) {
    const r = Math.random();
    if (r < 0.7 || mine.length === 0) {
      creates++;
      const lines = 1 + Math.floor(Math.random() * 3);
      const start = Math.floor(Math.random() * SKUS);
      const items = [];
      for (let k = 0; k < lines; k++) items.push({ sku: `${SKU_PREFIX}${((start + k) % SKUS) + 1}`, quantity: 1, unitPriceMinor: 1000 });
      sentAt.add(Date.now());
      const res = http.post(`${BASE}/orders`, JSON.stringify({ items, currency: 'EGP' }), {
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${token}`, 'Idempotency-Key': crypto.randomUUID() },
        tags: { type: 'create', phase: 'burst' },
      });
      count('create', res);
      if (res.status === 201) { okAt.add(Date.now()); mine.push(res.json('orderId')); }
      continue;
    }
    const id = mine[Math.floor(Math.random() * mine.length)];
    const type = r < 0.9 ? 'get' : 'history';
    const path = type === 'get' ? `/orders/${id}` : `/orders/${id}/history`;
    const res = http.get(`${BASE}${path}`, { headers: { Authorization: `Bearer ${token}` }, tags: { type, phase: 'burst', name: type === 'get' ? '/orders/{id}' : '/orders/{id}/history' } });
    count(type, res);
  }
}
