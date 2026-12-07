// Task 29: reduce one perf run's raw files to the exact (rounded) values the report prints, and
// store them in each level's raw JSON under "table". The report (report.mjs) only formats these;
// check-numbers.mjs verifies that every number in the report is in the raw files.
//
//   node scripts/perf/summarize.mjs docs/perf/raw/<label>
import { existsSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

const dir = process.argv[2];
if (!dir) { console.error('usage: summarize.mjs <raw dir>'); process.exit(2); }
const r1 = (x) => (x === null || x === undefined || Number.isNaN(x) ? null : Math.round(x * 10) / 10);
const r2 = (x) => (x === null || x === undefined || Number.isNaN(x) ? null : Math.round(x * 100) / 100);
const STEADY_SECONDS = 120;
const TYPES = ['create', 'get', 'history', 'login'];

for (const f of readdirSync(dir).filter((n) => /^L\d+\.json$/.test(n)).sort()) {
  const path = join(dir, f);
  const lv = JSON.parse(readFileSync(path, 'utf8'));
  const tag = f.replace('.json', '');
  const k6File = join(dir, `${tag}-k6.json`);
  if (lv.status !== 'ran' && !String(lv.status).startsWith('ran with problems')) { console.log(`${tag}: ${lv.status}`); continue; }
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
  writeFileSync(path, JSON.stringify(lv, null, 2));
  console.log(`${tag}: ${lv.table.achievedRps} req/s achieved of ${lv.rate}; errors ${lv.table.errorRatePct}%, 429 ${lv.table.rateLimitedPct}%; e2e p95 ${lv.endToEnd?.p95ms} ms; min free ${lv.table.machine.freeMBMinDuring} MB`);
}
