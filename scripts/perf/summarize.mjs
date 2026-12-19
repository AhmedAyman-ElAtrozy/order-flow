// Task 29: reduce one perf run's raw files to the exact (rounded) values the report prints, and
// store them in each level's raw JSON under "table". The report (report.mjs) only formats these;
// check-numbers.mjs verifies that every number in the report is in the raw files.
//
//   node scripts/perf/summarize.mjs docs/perf/raw/<label>
import { existsSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { statusOf } from './status-of.mjs';

const dir = process.argv[2];
if (!dir) { console.error('usage: summarize.mjs <raw dir>'); process.exit(2); }
const r1 = (x) => (x === null || x === undefined || Number.isNaN(x) ? null : Math.round(x * 10) / 10);
const r2 = (x) => (x === null || x === undefined || Number.isNaN(x) ? null : Math.round(x * 100) / 100);
const STEADY_SECONDS = 120;
const TYPES = ['create', 'get', 'history', 'login'];
// Task 38: the floor this run used, the usual floor, free memory before and the minimum seen during
// the run (sampler, every 2 s); belowUsualFloor = the minimum fell under the usual 2500 MB, so
// memory pressure may have affected the run's latency.
function floorOf(lv) {
  const usual = lv.usualFloorMB ?? 2500;
  const min = lv.table.machine.freeMBMinDuring;
  lv.table.memory = { floorMB: lv.minFreeMB ?? null, usualFloorMB: usual, freeMBBefore: lv.freeMBAtStart ?? lv.table.machine.freeMBBefore ?? null,
    freeMBMinDuring: min, belowUsualFloor: typeof min === 'number' ? min < usual : null };
}

for (const f of readdirSync(dir).filter((n) => /^L\d+\.json$/.test(n)).sort()) {
  const path = join(dir, f);
  const lv = JSON.parse(readFileSync(path, 'utf8'));
  const tag = f.replace('.json', '');
  const k6File = join(dir, `${tag}-k6.json`);
  if (lv.status !== 'ran' && !String(lv.status).startsWith('ran with problems')) { console.log(`${tag}: ${statusOf(lv)}`); continue; }
  if (!existsSync(k6File)) { lv.status = 'ran with problems: no k6 summary'; writeFileSync(path, JSON.stringify(lv, null, 2)); continue; }
  const m = JSON.parse(readFileSync(k6File, 'utf8')).metrics;
  const get = (name) => m[name] ?? null;
  const types = {};
  let traffic = 0, errors = 0, limited = 0, total = 0;
  for (const t of TYPES) {
    const reqs = get(`http_reqs{phase:steady,type:${t}}`)?.count ?? 0;
    const d = get(`http_req_duration{phase:steady,type:${t}}`) ?? {};
    const ok = get(`ok_${t}{phase:steady}`)?.count ?? 0;
    const lim = get(`rate_limited_${t}{phase:steady}`)?.count ?? 0;
    const err = get(`errors_${t}{phase:steady}`)?.count ?? 0;
    types[t] = { requests: reqs, ok, rateLimited429: lim, errors: err, p50ms: r1(d.med), p95ms: r1(d['p(95)']), p99ms: r1(d['p(99)']), maxms: r1(d.max) };
    total += reqs; errors += err; limited += lim;
    if (t !== 'login') traffic += reqs;
  }
  const samples = existsSync(join(dir, `${tag}-samples.jsonl`))
    ? readFileSync(join(dir, `${tag}-samples.jsonl`), 'utf8').split(/\r?\n/).filter((l) => l.startsWith('{') && !l.includes('"abort"')).map((l) => JSON.parse(l))
    : [];
  const max = (k) => { const v = samples.map((s) => s[k]).filter((x) => typeof x === 'number'); return v.length ? Math.max(...v) : null; };
  const min = (k) => { const v = samples.map((s) => s[k]).filter((x) => typeof x === 'number'); return v.length ? Math.min(...v) : null; };
  const avg = (k) => { const v = samples.map((s) => s[k]).filter((x) => typeof x === 'number'); return v.length ? v.reduce((a, b) => a + b, 0) / v.length : null; };
  lv.table = {
    targetRps: lv.rate,
    achievedRps: r2(traffic / STEADY_SECONDS),
    steadyRequests: total,
    errorRatePct: r2(total ? (100 * errors) / total : 0),
    rateLimitedPct: r2(total ? (100 * limited) / total : 0),
    types,
    mixPct: { create: r1(traffic ? (100 * types.create.requests) / traffic : 0), get: r1(traffic ? (100 * types.get.requests) / traffic : 0), history: r1(traffic ? (100 * types.history.requests) / traffic : 0) },
    endToEnd: lv.endToEnd ?? null,
    backlog: {
      orchOutboxMaxUnpublished: max('orchOutboxUnpublished'), orchOutboxMaxOldestAgeSec: r2(max('orchOutboxOldestAgeSec')),
      invOutboxMaxUnpublished: max('invOutboxUnpublished'), invOutboxMaxOldestAgeSec: r2(max('invOutboxOldestAgeSec')),
    },
    machine: {
      freeMBBefore: lv.before?.freeRamMB ?? null, freeMBAfter: lv.after?.freeRamMB ?? null, freeMBMinDuring: min('freeMB'),
      dockerVmMBBefore: lv.before?.dockerVmWorkingSetMB ?? null, dockerVmMBAfter: lv.after?.dockerVmWorkingSetMB ?? null, dockerVmMBMaxDuring: max('dockerVmMB'),
      cpuPctBefore: lv.before?.cpuLoadPercent ?? null, cpuPctAfter: lv.after?.cpuLoadPercent ?? null, cpuPctAvgDuring: r1(avg('cpuPercent')), cpuPctMaxDuring: max('cpuPercent'),
      samples: samples.length,
    },
  };
  floorOf(lv);
  // Task 38: throughput and queues (only when the level recorded them).
  if (lv.capacity) {
    const t0 = Date.parse(lv.capacity.windowStart);
    const inWin = (x) => { const ms = Date.parse(x.t); return ms >= t0 + 30000 && ms < t0 + 150000; };
    const sec = (x) => (Date.parse(x.t) - t0) / 1000;
    // least-squares slope (units per second) of a series over the measured window
    const slope = (rows, f) => {
      const pts = rows.filter(inWin).map((x) => [sec(x), f(x)]).filter(([, y]) => typeof y === 'number' && y >= 0);
      if (pts.length < 3) return null;
      const mx = pts.reduce((a, [x]) => a + x, 0) / pts.length, my = pts.reduce((a, [, y]) => a + y, 0) / pts.length;
      const sxx = pts.reduce((a, [x]) => a + (x - mx) ** 2, 0);
      return sxx ? r2(pts.reduce((a, [x, y]) => a + (x - mx) * (y - my), 0) / sxx) : null;
    };
    const endOf = (rows, f) => { const w = rows.filter(inWin).map(f).filter((y) => typeof y === 'number'); return w.length ? w[w.length - 1] : null; };
    const qFile = join(dir, `${tag}-queues.jsonl`);
    const queues = existsSync(qFile) ? readFileSync(qFile, 'utf8').split(/\r?\n/).filter((l) => l.startsWith('{')).map((l) => JSON.parse(l)) : [];
    const qmax = (f) => { const v = queues.map(f).filter((x) => typeof x === 'number' && x >= 0); return v.length ? Math.max(...v) : null; };
    const payOpen = (x) => (x.paymentAttemptsOpen ? Object.values(x.paymentAttemptsOpen).reduce((a, b) => a + b, 0) : null);
    const procs = ['gateway', 'orchestrator', 'inventory', 'payment', 'k6', 'dockerVm'];
    const cpu = {};
    for (const pr of procs) {
      const v = samples.filter(inWin).map((x) => x.cpuCorePct?.[pr]).filter((y) => typeof y === 'number');
      cpu[pr] = v.length ? { avg: r1(v.reduce((a, b) => a + b, 0) / v.length), max: r1(Math.max(...v)) } : null;
    }
    const waitingKeys = ['PENDING', 'STOCK_RESERVED', 'PAYMENT_PENDING', 'PAYMENT_UNKNOWN'];
    const waitingTotal = (x) => (x.waiting ? waitingKeys.reduce((a, k) => a + (x.waiting[k] || 0), 0) : null);
    lv.table.throughput = {
      acceptedOrdersPerSec: r2(types.create.ok / STEADY_SECONDS),
      dbCreatedPerSec: r2(lv.capacity.createdInWindow / STEADY_SECONDS),
      finalOrdersPerSec: r2(lv.capacity.finalInWindow / STEADY_SECONDS),
      createdInWindow: lv.capacity.createdInWindow,
      finalInWindow: lv.capacity.finalInWindow,
      drainAfterLastCreatedS: lv.capacity.drainAfterLastCreatedS,
      nonOkPct: r2(total ? (100 * (errors + limited)) / total : 0),
      droppedIterations: get('dropped_iterations')?.count ?? 0,
    };
    lv.table.queues = {
      orchOutboxSlopePerSec: slope(samples, (x) => x.orchOutboxUnpublished), orchOutboxAtWindowEnd: endOf(samples, (x) => x.orchOutboxUnpublished),
      invOutboxSlopePerSec: slope(samples, (x) => x.invOutboxUnpublished), invOutboxAtWindowEnd: endOf(samples, (x) => x.invOutboxUnpublished),
      paymentOpenMax: (() => { const v = samples.map(payOpen).filter((y) => typeof y === 'number'); return v.length ? Math.max(...v) : null; })(),
      paymentOpenSlopePerSec: slope(samples, payOpen),
      orchDbPoolAcquiredMax: (() => { const v = samples.map((x) => x.orchDbPool?.acquired).filter((y) => typeof y === 'number'); return v.length ? Math.max(...v) : null; })(),
      orchDbPoolMax: (() => { const v = samples.map((x) => x.orchDbPool?.max).filter((y) => typeof y === 'number'); return v.length ? Math.max(...v) : null; })(),
      lagInventoryOrdersMax: qmax((x) => x.lag?.inventoryOrders), lagOrchestratorInventoryMax: qmax((x) => x.lag?.orchestratorInventory),
      lagInventoryOrdersSlopePerSec: slope(queues, (x) => x.lag?.inventoryOrders), lagOrchestratorInventorySlopePerSec: slope(queues, (x) => x.lag?.orchestratorInventory),
      waitingMax: Object.fromEntries(waitingKeys.map((k) => [k, qmax((x) => x.waiting?.[k])])),
      waitingAtWindowEnd: Object.fromEntries(waitingKeys.map((k) => [k, endOf(queues, (x) => x.waiting?.[k])])),
      waitingTotalSlopePerSec: slope(queues, waitingTotal),
      queueSamples: queues.length,
    };
    lv.table.cpuCorePct = cpu;
  }
  writeFileSync(path, JSON.stringify(lv, null, 2));
  console.log(`${tag}: ${lv.table.achievedRps} req/s achieved of ${lv.rate}; errors ${lv.table.errorRatePct}%, 429 ${lv.table.rateLimitedPct}%; e2e p95 ${lv.endToEnd?.p95ms} ms; min free ${lv.table.machine.freeMBMinDuring} MB`);
}

// Task 38: a burst (B<n>.json, perf.ps1 -Burst). k6 timestamps for the accept time, the database
// for completion; samples and queues cover the whole burst, including the drain after k6 ended.
for (const f of readdirSync(dir).filter((n) => /^B\d+\.json$/.test(n)).sort()) {
  const path = join(dir, f);
  const lv = JSON.parse(readFileSync(path, 'utf8').replace(/^﻿/, ''));
  const tag = f.replace('.json', '');
  const k6File = join(dir, `${tag}-k6.json`);
  if (lv.status !== 'ran' && !String(lv.status).startsWith('ran with problems')) { console.log(`${tag}: ${statusOf(lv)}`); continue; }
  if (!existsSync(k6File)) { lv.status = 'ran with problems: no k6 summary'; writeFileSync(path, JSON.stringify(lv, null, 2)); continue; }
  const m = JSON.parse(readFileSync(k6File, 'utf8').replace(/^﻿/, '')).metrics;
  const get = (name) => m[name] ?? null;
  const types = {};
  let total = 0, errors = 0, limited = 0;
  for (const t of ['create', 'get', 'history']) {
    const d = get(`http_req_duration{phase:burst,type:${t}}`) ?? {};
    const reqs = get(`http_reqs{phase:burst,type:${t}}`)?.count ?? 0;
    const ok = get(`ok_${t}{phase:burst}`)?.count ?? 0;
    const lim = get(`rate_limited_${t}{phase:burst}`)?.count ?? 0;
    const err = get(`errors_${t}{phase:burst}`)?.count ?? 0;
    types[t] = { requests: reqs, ok, rateLimited429: lim, errors: err, p50ms: r1(d.med), p95ms: r1(d['p(95)']), p99ms: r1(d['p(99)']), maxms: r1(d.max) };
    total += reqs; errors += err; limited += lim;
  }
  const firstSent = get('create_sent_at')?.min ?? null;
  const lastOk = get('create_ok_at')?.max ?? null;
  const acceptS = firstSent != null && lastOk != null ? r2((lastOk - firstSent) / 1000) : null;
  const read = (name) => (existsSync(join(dir, name)) ? readFileSync(join(dir, name), 'utf8').split(/\r?\n/).filter((l) => l.startsWith('{') && !l.includes('"abort"')).map((l) => JSON.parse(l)) : []);
  const samples = read(`${tag}-samples.jsonl`);
  const queues = read(`${tag}-queues.jsonl`);
  const maxOf = (rows, fn) => { const v = rows.map(fn).filter((x) => typeof x === 'number' && x >= 0); return v.length ? Math.max(...v) : null; };
  const db = lv.burstDb || {};
  const cpu = {};
  for (const pr of ['gateway', 'orchestrator', 'inventory', 'payment', 'k6', 'dockerVm']) {
    const v = samples.map((x) => x.cpuCorePct?.[pr]).filter((y) => typeof y === 'number');
    cpu[pr] = v.length ? { avg: r1(v.reduce((a, b) => a + b, 0) / v.length), max: r1(Math.max(...v)) } : null;
  }
  lv.table = {
    burst: lv.burst,
    ordersAccepted: types.create.ok,
    // (a) gateway 2xx: first create sent -> last 2xx create back (k6 clock)
    acceptSeconds: acceptS,
    acceptedOrdersPerSec: acceptS ? r2(types.create.ok / acceptS) : null,
    // (b) first order created -> every order final (database clock)
    firstCreatedToAllFinalS: db.firstCreatedToAllFinalS ?? null,
    endToEndOrdersPerSec: db.firstCreatedToAllFinalS ? r2(db.final / db.firstCreatedToAllFinalS) : null,
    ordersFinal: db.final ?? null,
    dbFirstToLastCreatedS: db.firstToLastCreatedS ?? null,
    // (c) per order, created -> first final state
    endToEnd: lv.endToEnd ?? null,
    // (d)
    requests: total, errors, rateLimited429: limited,
    errorRatePct: r2(total ? (100 * errors) / total : 0), rateLimitedPct: r2(total ? (100 * limited) / total : 0),
    mixPct: { create: r1(total ? (100 * types.create.requests) / total : 0), get: r1(total ? (100 * types.get.requests) / total : 0), history: r1(total ? (100 * types.history.requests) / total : 0) },
    types,
    // (e) whole burst including the drain
    backlog: {
      orchOutboxMaxUnpublished: maxOf(samples, (x) => x.orchOutboxUnpublished), orchOutboxMaxOldestAgeSec: r2(maxOf(samples, (x) => x.orchOutboxOldestAgeSec)),
      invOutboxMaxUnpublished: maxOf(samples, (x) => x.invOutboxUnpublished), invOutboxMaxOldestAgeSec: r2(maxOf(samples, (x) => x.invOutboxOldestAgeSec)),
    },
    queues: {
      lagInventoryOrdersMax: maxOf(queues, (x) => x.lag?.inventoryOrders), lagOrchestratorInventoryMax: maxOf(queues, (x) => x.lag?.orchestratorInventory),
      waitingMax: Object.fromEntries(['PENDING', 'STOCK_RESERVED', 'PAYMENT_PENDING', 'PAYMENT_UNKNOWN'].map((k) => [k, maxOf(queues, (x) => x.waiting?.[k])])),
      paymentOpenMax: maxOf(samples, (x) => (x.paymentAttemptsOpen ? Object.values(x.paymentAttemptsOpen).reduce((a, b) => a + b, 0) : null)),
      queueSamples: queues.length,
    },
    cpuCorePct: cpu,
    machine: {
      freeMBBefore: lv.before?.freeRamMB ?? null, freeMBAfter: lv.after?.freeRamMB ?? null, freeMBMinDuring: (() => { const v = samples.map((s) => s.freeMB).filter((x) => typeof x === 'number'); return v.length ? Math.min(...v) : null; })(),
      cpuPctAvgDuring: r1((() => { const v = samples.map((s) => s.cpuPercent).filter((x) => typeof x === 'number'); return v.length ? v.reduce((a, b) => a + b, 0) / v.length : null; })()),
      cpuPctMaxDuring: maxOf(samples, (x) => x.cpuPercent),
      samples: samples.length,
    },
  };
  floorOf(lv);
  writeFileSync(path, JSON.stringify(lv, null, 2));
  console.log(`${tag}: ${types.create.ok} accepted in ${acceptS} s (${lv.table.acceptedOrdersPerSec}/s); all final after ${lv.table.firstCreatedToAllFinalS} s (${lv.table.endToEndOrdersPerSec}/s); e2e p95 ${lv.endToEnd?.p95ms} ms; errors ${errors}, 429 ${limited}`);
}
