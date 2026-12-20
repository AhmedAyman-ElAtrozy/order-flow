// Task 38: capacity analysis from the raw perf files ONLY (docs/perf/raw/<label>/L<rate>.json after
// summarize.mjs). Two commands:
//
//   node scripts/perf/capacity.mjs check <rate> <label> [<label> ...]
//       prints the saturation verdict of one level over the runs (labels) that have it; exit 0 =
//       not saturated, 10 = saturated, 3 = no run of that level has a measured table (not run).
//   node scripts/perf/capacity.mjs report <out.md> <date> <label> [<label> ...]
//       writes docs/perf/raw/capacity-analysis/capacity.json (every derived number) and the report.
//
// Saturation rules (Task 38), each checked per run against that run's raw numbers:
//   S-rate     achieved traffic rate < 95% of the target (k6, the 120 s window)
//   S-errors   non-2xx responses (errors and 429) > 1% of the window's requests
//   S-latency  end-to-end p95 > 2 x the 5 req/s reference (mean of the reference runs' p95)
//   S-backlog  an outbox backlog that keeps growing: least-squares slope over the window
//              >= 1 row/s (at least ~120 rows added in 120 s) on either outbox
// A level is SATURATED when at least half of its runs meet at least one rule.
import { existsSync, mkdirSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { join, resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { statusOf } from './status-of.mjs';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..');
const RAW = join(ROOT, 'docs', 'perf', 'raw');
const REF_RATE = 5;
const r1 = (x) => (x === null || x === undefined || Number.isNaN(x) ? null : Math.round(x * 10) / 10);
const r2 = (x) => (x === null || x === undefined || Number.isNaN(x) ? null : Math.round(x * 100) / 100);
const mean = (a) => (a.length ? a.reduce((x, y) => x + y, 0) / a.length : null);

function load(labels) {
  const runs = [];
  for (const label of labels) {
    const dir = join(RAW, label);
    if (!existsSync(dir)) continue;
    for (const f of readdirSync(dir).filter((n) => /^L\d+\.json$/.test(n))) {
      const lv = JSON.parse(readFileSync(join(dir, f), 'utf8').replace(/^﻿/, ''));
      lv.status = statusOf(lv); // a level file without a status is "no result", never "undefined"
      runs.push({ label, file: `${label}/${f}`, rate: lv.rate, lv });
    }
  }
  return runs;
}

function refP95(runs) {
  const v = runs.filter((r) => r.rate === REF_RATE && r.lv.table?.endToEnd?.p95ms != null).map((r) => r.lv.table.endToEnd.p95ms);
  return v.length ? r2(mean(v)) : null;
}

// The 2026-12-19 rerun (owner's decision): KNEE_P95_MS=2000 makes the knee "non-2xx > 1% OR
// end-to-end p95 > 2000 ms", one run per level. The other rules (rate, backlog, 2 x reference)
// are then printed as observations only and decide nothing.
const KNEE_P95_MS = process.env.KNEE_P95_MS ? Number(process.env.KNEE_P95_MS) : null;

function allRulesOf(run, ref) {
  const t = run.lv.table;
  const hits = [];
  if (t.achievedRps < 0.95 * t.targetRps) hits.push(`S-rate (${t.achievedRps} < 95% of ${t.targetRps})`);
  const nonOk = t.throughput?.nonOkPct ?? r2(t.errorRatePct + t.rateLimitedPct);
  if (nonOk > 1) hits.push(`S-errors (${nonOk}% non-2xx)`);
  if (ref != null && t.endToEnd?.p95ms > 2 * ref) hits.push(`S-latency (e2e p95 ${t.endToEnd.p95ms} ms > 2 x ${ref} ms)`);
  const q = t.queues || {};
  for (const [k, name] of [['orchOutboxSlopePerSec', 'Orchestrator'], ['invOutboxSlopePerSec', 'Inventory']]) {
    if (q[k] != null && q[k] >= 1) hits.push(`S-backlog (${name} outbox +${q[k]} rows/s)`);
  }
  return hits;
}

function rulesOf(run, ref) {
  if (KNEE_P95_MS == null) return allRulesOf(run, ref);
  const t = run.lv.table;
  const hits = [];
  const nonOk = t.throughput?.nonOkPct ?? r2(t.errorRatePct + t.rateLimitedPct);
  if (nonOk > 1) hits.push(`K-errors (${nonOk}% non-2xx)`);
  if (t.endToEnd?.p95ms > KNEE_P95_MS) hits.push(`K-latency (e2e p95 ${t.endToEnd.p95ms} ms > ${KNEE_P95_MS} ms)`);
  return hits;
}

// observations: in knee mode, the old rules that a run met (informative only)
function observationsOf(run, ref) {
  return KNEE_P95_MS == null ? [] : allRulesOf(run, ref).filter((h) => !h.startsWith('S-errors'));
}

function invOf(lv) {
  const inv = lv.invariants;
  if (!inv) return 'n/a';
  const bad = Object.entries(inv).filter(([, x]) => !x.ok).map(([k]) => k);
  return bad.length ? `FAIL ${bad.join(',')}` : 'PASS';
}

function verdict(runs, rate, ref) {
  const level = runs.filter((r) => r.rate === rate);
  const measured = level.filter((r) => r.lv.table);
  const notRun = level.filter((r) => !r.lv.table).map((r) => `${r.label}: ${r.lv.status}`);
  const perRun = measured.map((r) => ({ label: r.label, hits: rulesOf(r, ref) }));
  const saturatedRuns = perRun.filter((p) => p.hits.length).length;
  return { rate, measuredRuns: measured.length, notRun, perRun, saturatedRuns, saturated: measured.length > 0 && saturatedRuns * 2 >= measured.length };
}

const [cmd, ...rest] = process.argv.slice(2);
if (cmd === 'check') {
  const [rate, ...labels] = rest;
  const runs = load(labels);
  const ref = refP95(runs);
  const v = verdict(runs, Number(rate), ref);
  console.log(`level ${rate} req/s: ${v.measuredRuns} measured run(s), reference e2e p95 ${ref ?? 'n/a'} ms`);
  if (KNEE_P95_MS != null) console.log(`knee rule: non-2xx > 1% or e2e p95 > ${KNEE_P95_MS} ms`);
  for (const p of v.perRun) console.log(`  ${p.label}: ${p.hits.length ? p.hits.join('; ') : 'no rule met'}`);
  for (const r of runs.filter((x) => x.rate === Number(rate) && x.lv.table)) {
    const o = observationsOf(r, ref);
    const e = r.lv.table.endToEnd || {};
    console.log(`  ${r.label}: e2e p50/p95/p99 ${e.p50ms}/${e.p95ms}/${e.p99ms} ms, non-2xx ${r.lv.table.throughput?.nonOkPct}%, invariants ${invOf(r.lv)}${o.length ? `; observed (decides nothing): ${o.join('; ')}` : ''}`);
  }
  for (const n of v.notRun) console.log(`  ${n}`);
  if (!v.measuredRuns) { console.log('VERDICT: not run'); process.exit(3); }
  console.log(`VERDICT: ${v.saturated ? 'SATURATED' : 'not saturated'} (${v.saturatedRuns} of ${v.measuredRuns} runs meet a rule)`);
  process.exit(v.saturated ? 10 : 0);
}
if (cmd !== 'report') { console.error('usage: capacity.mjs check <rate> <label>... | report <out.md> <date> <label>...'); process.exit(2); }

// ---------------------------------------------------------------- report
const [out, date, ...labels] = rest;
const runs = load(labels);
const ref = refP95(runs);
const rates = [...new Set(runs.map((r) => r.rate))].sort((a, b) => a - b);
const verdicts = rates.map((rate) => verdict(runs, rate, ref));
const knee = verdicts.find((v) => v.saturated) || null;
const lastOk = [...verdicts].reverse().find((v) => v.measuredRuns && !v.saturated && (!knee || v.rate < knee.rate)) || null;
const agg = (rate, f) => { const v = runs.filter((r) => r.rate === rate && r.lv.table).map((r) => f(r.lv.table)).filter((x) => typeof x === 'number'); return v.length ? { mean: r2(mean(v)), min: Math.min(...v), max: Math.max(...v), n: v.length } : null; };
const levels = rates.map((rate) => ({
  rate,
  verdict: verdicts.find((v) => v.rate === rate),
  acceptedOrdersPerSec: agg(rate, (t) => t.throughput?.acceptedOrdersPerSec),
  finalOrdersPerSec: agg(rate, (t) => t.throughput?.finalOrdersPerSec),
  achievedRps: agg(rate, (t) => t.achievedRps),
  e2eP95: agg(rate, (t) => t.endToEnd?.p95ms),
}));
// Task 38 burst runs: B<n>.json in any of the labels (perf.ps1 -Burst)
const bursts = [];
for (const label of labels) {
  const dir = join(RAW, label);
  if (!existsSync(dir)) continue;
  for (const f of readdirSync(dir).filter((n) => /^B\d+\.json$/.test(n))) {
    const lv = JSON.parse(readFileSync(join(dir, f), 'utf8').replace(/^﻿/, ''));
    lv.status = statusOf(lv);
    bursts.push({ label, file: `${label}/${f}`, lv });
  }
}
bursts.sort((a, b) => a.label.localeCompare(b.label));
const bAgg = (f) => { const v = bursts.filter((b) => b.lv.table).map((b) => f(b.lv.table)).filter((x) => typeof x === 'number'); return v.length ? { mean: r2(mean(v)), min: Math.min(...v), max: Math.max(...v), n: v.length } : null; };
const burstSummary = bursts.length ? {
  runs: bursts.length, measured: bursts.filter((b) => b.lv.table).length,
  acceptSeconds: bAgg((t) => t.acceptSeconds), acceptedOrdersPerSec: bAgg((t) => t.acceptedOrdersPerSec),
  firstCreatedToAllFinalS: bAgg((t) => t.firstCreatedToAllFinalS), endToEndOrdersPerSec: bAgg((t) => t.endToEndOrdersPerSec),
  e2eP95: bAgg((t) => t.endToEnd?.p95ms), e2eMax: bAgg((t) => t.endToEnd?.maxms),
} : null;
const env0 = (() => { for (const l of labels) { const f = join(RAW, l, 'env.json'); if (existsSync(f)) return JSON.parse(readFileSync(f, 'utf8').replace(/^﻿/, '')); } return null; })();
const cfg0 = (() => { for (const l of labels) { const f = join(RAW, l, 'run-config.json'); if (existsSync(f)) return JSON.parse(readFileSync(f, 'utf8').replace(/^﻿/, '')); } return null; })();
const stagesFile = join(RAW, 'capacity-analysis', 'stages.json');
const stages = existsSync(stagesFile) ? JSON.parse(readFileSync(stagesFile, 'utf8').replace(/^﻿/, '')) : {};
const summary = { generatedFrom: labels, referenceRate: REF_RATE, referenceE2eP95ms: ref, kneeRate: knee?.rate ?? null, lastUnsaturatedRate: lastOk?.rate ?? null, levels, burst: burstSummary };
mkdirSync(join(RAW, 'capacity-analysis'), { recursive: true });
writeFileSync(join(RAW, 'capacity-analysis', 'capacity.json'), JSON.stringify(summary, null, 2));

const v = (x) => (x === null || x === undefined ? 'n/a' : String(x));
const memMark = (t) => (t.memory?.belowUsualFloor ? '**ran below the usual floor**' : t.memory?.belowUsualFloor === false ? 'above the usual floor' : 'n/a');
const L = [];
L.push(`# OrderFlow capacity on one laptop (${date})`);
L.push('');
L.push(`Generated by \`node scripts/perf/capacity.mjs report\` from \`docs/perf/raw/{${labels.join(',')}}/\` (after \`summarize.mjs\`) and \`docs/perf/raw/capacity-analysis/stages.json\`. Do not edit by hand. \`node scripts/perf/check-numbers.mjs ${out} ${labels.join(' ')} capacity-analysis\` checks that every number in the tables is in those raw files.`);
L.push('');
L.push('> **This is this machine\'s limit, not the system\'s.** One 16 GB laptop ran the four services, Postgres, Kafka (one broker), Redis AND the k6 load generator, all competing for the same CPU and memory. No production claim is made, and none should be read into these numbers.');
L.push('');
if (cfg0) {
  const fl = cfg0.minFreeMB ?? 2500, usual = cfg0.usualFloorMB ?? 2500;
  L.push(`> **Memory floor for these runs: ${fl} MB** (\`perf.ps1 -MinFreeMB ${fl}\`; the usual floor, kept by every other script, is ${usual} MB). The watchdog stops k6 under the floor and the run is reported "not run: memory (X MB free)". Free memory before each run and the minimum seen during it are in the tables; a run whose minimum fell under ${usual} MB is marked **ran below the usual floor**, because memory pressure may have affected its latency.`);
  L.push('');
}
if (existsSync(join(RAW, 'capacity-attempt1-refused-2500'))) { L.push('A first attempt at the usual 2500 MB floor was refused at every level it reached (L5, L50, L100, L200; two runs and one retry each, all "not run: memory"): `docs/perf/raw/capacity-attempt1-refused-2500/`.'); L.push(''); }
if (existsSync(join(RAW, 'capacity-attempt2-floor1000'))) { L.push('A second attempt (2026-12-14, floor 1000 MB, the old one-process-per-100-envelopes validator) is kept as it was in `docs/perf/raw/capacity-attempt2-floor1000/` (its README has every run): partly refused for memory, knee at L100 under the rules of that night (e2e p95 19,447.8 ms). It is not part of the tables below.'); L.push(''); }
const lvl = (rate) => levels.find((x) => x.rate === rate);
if (knee) {
  const k = lvl(knee.rate);
  const why = knee.perRun.map((p) => `${p.label}: ${p.hits.length ? p.hits.join('; ') : 'no rule met'}`).join(' / ');
  L.push(`**Result:** the first saturated level is **${knee.rate} req/s** (${knee.saturatedRuns} of ${knee.measuredRuns} runs meet a rule: ${why}).`
    + (lastOk ? ` The last level that held is **${lastOk.rate} req/s**: there the gateway accepted ${lvl(lastOk.rate).acceptedOrdersPerSec?.mean} orders/s and ${lvl(lastOk.rate).finalOrdersPerSec?.mean} orders/s reached a final state end to end (means over ${lvl(lastOk.rate).acceptedOrdersPerSec?.n} runs).` : '')
    + ` At ${knee.rate} req/s: ${k.acceptedOrdersPerSec?.mean} orders/s accepted, ${k.finalOrdersPerSec?.mean} orders/s final (means over ${k.acceptedOrdersPerSec?.n} runs).`);
} else {
  L.push(`**Result:** no measured level met a saturation rule${lastOk ? `; the highest level measured is ${lastOk.rate} req/s` : ''}. The saturation point of this machine was **not** found (see "Not run" below).`);
}
L.push('');
L.push('## Conditions');
L.push('');
if (env0) {
  L.push('| Item | Value |');
  L.push('|---|---|');
  L.push(`| CPU | ${env0.cpuModel}, ${env0.physicalCores} physical / ${env0.logicalCores} logical cores |`);
  L.push(`| RAM | ${env0.totalRamMB} MB total; free memory before each level is in the per-run table |`);
  L.push(`| Docker VM | limit ${env0.dockerVmMemTotalMB} MB, ${env0.dockerVmCpus} CPUs |`);
  L.push(`| OS | ${env0.os} |`);
  L.push(`| Versions | JDK ${env0.versions.jdk}; Go ${env0.versions.go}; Node ${env0.versions.node}; ${env0.versions.k6}; ${env0.versions.postgres}; ${env0.versions.kafkaImage}; ${env0.versions.redisImage} |`);
  L.push(`| Commit | \`${env0.gitCommit}\` |`);
  L.push('');
}
if (cfg0) {
  L.push(`**Load-test users: ${cfg0.users}** synthetic customers (\`loadtest-01..${cfg0.users}\`, \`scripts/seed-loadtest-users.mjs --count ${cfg0.users}\`), so at the highest target each user averages well under its own limit. Gateway rate limits for the run (\`run-config.json\` of each run):`);
  L.push('');
  L.push('| Setting | Value in this run |');
  L.push('|---|---|');
  for (const [k, x] of Object.entries(cfg0.gatewayEnv)) L.push(`| \`${k}\` | ${x} |`);
  L.push('');
  L.push(`Changed from the documented defaults for this test: ${cfg0.changedFromDefaults?.length ? cfg0.changedFromDefaults.join(', ') : 'nothing'}. ${cfg0.note}`);
  L.push('');
}
L.push('Load shape: `perf/k6/orderflow.js` unchanged (30 s warm-up, 120 s measured, 70% `POST /orders`, 20% `GET /orders/{id}`, 10% `GET /orders/{id}/history`, 1 login every 10 s), driven by `scripts/perf.ps1`: fresh services per level, the level\'s own SKUs (1,000,000 units each), payments on (scenario SUCCESS). Each run is one `-Label` folder; ' + (KNEE_P95_MS != null ? 'each level ran once.' : 'a level ran at most three times.'));
L.push('');
if (KNEE_P95_MS != null) {
  L.push(`**Knee rule** (decided before the run): the climb stops at the first level where non-2xx responses (errors and 429) exceed 1% of the window's requests, OR the end-to-end p95 exceeds ${KNEE_P95_MS} ms. Each level ran once, so one run decides. The older rules (achieved rate < 95% of target, e2e p95 > 2 x the 5 req/s reference, an outbox growing >= 1 row/s) are listed per run as observations and decide nothing.`);
} else {
  L.push('**Saturation rules**, checked on each run: S-rate (achieved < 95% of target), S-errors (non-2xx incl. 429 > 1%), S-latency (end-to-end p95 > 2 x the 5 req/s reference), S-backlog (an outbox growing by >= 1 row/s over the window, least-squares). A level is saturated when at least half of its runs meet a rule.');
}
L.push('');
L.push('## Summary per level (means over the runs)');
L.push('');
L.push(`End-to-end p95 at ${REF_RATE} req/s = ${v(ref)} ms (mean of its runs)` + (KNEE_P95_MS != null ? '; the reference for the observation "2 x reference" only.' : ': the reference for S-latency.'));
L.push('');
L.push('| Target req/s | Runs | Achieved req/s | (a) Orders/s accepted (POST /orders 2xx) | (b) Orders/s final end to end | E2E p95 ms | Runs meeting a rule | Verdict |');
L.push('|---|---|---|---|---|---|---|---|');
for (const x of levels) {
  L.push(`| ${x.rate} | ${x.verdict.measuredRuns} | ${v(x.achievedRps?.mean)} | ${v(x.acceptedOrdersPerSec?.mean)} | ${v(x.finalOrdersPerSec?.mean)} | ${v(x.e2eP95?.mean)} | ${x.verdict.saturatedRuns} | ${x.verdict.measuredRuns ? (x.verdict.saturated ? 'SATURATED' : 'holds') : 'not run'} |`);
}
L.push('');
L.push('## Every run');
L.push('');
L.push('(a) = `POST /orders` 2xx in the 120 s window / 120 (k6). (b) = orders whose first final state (CONFIRMED, CANCELLED, REJECTED_OUT_OF_STOCK) was written inside the same window / 120 (database). Latencies in ms; error rate = non-2xx except 429; 429 shown apart.');
L.push('');
L.push('| Run | Target | Achieved | (a) accepted/s | (b) final/s | POST p50 / p95 / p99 | GET p50 / p95 / p99 | E2E p50 / p95 / p99 | Error % | 429 % | Dropped iterations | Drain after last order, s | Free MB before / min during | Memory | Invariants I1-I9 | Rules met |' + (KNEE_P95_MS != null ? ' Observed (decides nothing) |' : ''));
L.push('|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|' + (KNEE_P95_MS != null ? '---|' : ''));
for (const r of [...runs].sort((a, b) => a.rate - b.rate || a.label.localeCompare(b.label))) {
  const t = r.lv.table;
  if (!t) { L.push(`| ${r.label} | ${r.rate} | ${r.lv.status} |  |  |  |  |  |  |  |  |  |  |  | ${invOf(r.lv)} |  |` + (KNEE_P95_MS != null ? '  |' : '')); continue; }
  const c = t.types.create, g = t.types.get, e = t.endToEnd || {}, th = t.throughput || {};
  const hits = rulesOf(r, ref);
  const obs = observationsOf(r, ref);
  L.push(`| ${r.label} | ${t.targetRps} | ${t.achievedRps} | ${v(th.acceptedOrdersPerSec)} | ${v(th.finalOrdersPerSec)} | ${v(c.p50ms)} / ${v(c.p95ms)} / ${v(c.p99ms)} | ${v(g.p50ms)} / ${v(g.p95ms)} / ${v(g.p99ms)} | ${v(e.p50ms)} / ${v(e.p95ms)} / ${v(e.p99ms)} | ${t.errorRatePct} | ${t.rateLimitedPct} | ${v(th.droppedIterations)} | ${v(th.drainAfterLastCreatedS)} | ${v(t.memory?.freeMBBefore)} / ${v(t.memory?.freeMBMinDuring)} | ${memMark(t)} | ${invOf(r.lv)} | ${hits.length ? hits.map((h) => h.split(' ')[0]).join(', ') : 'none'} |` + (KNEE_P95_MS != null ? ` ${obs.length ? obs.map((h) => h.split(' ')[0]).join(', ') : 'none'} |` : ''));
}
L.push('');
L.push('## Where it stops: queues and CPU per run');
L.push('');
L.push('Outbox rows from the services\' `/metrics` every 2 s; consumer lag and orders waiting per state every 10 s (`L<rate>-queues.jsonl`). Slopes are least-squares over the 120 s window, per second; a queue that keeps growing has a clearly positive slope. CPU is in % of ONE logical core (100 = one core fully busy; the machine has ' + (env0 ? env0.logicalCores : 'n/a') + ' logical cores), average over the window.');
L.push('');
L.push('| Run | Target | Orch outbox max rows / max age s / slope | Inv outbox max rows / max age s / slope | Lag inventory-orders max / slope | Lag orchestrator-inventory max / slope | Waiting max PENDING / STOCK_RESERVED / PAYMENT_PENDING | Waiting slope | Payment attempts open max / slope | Orch DB pool acquired max / size |');
L.push('|---|---|---|---|---|---|---|---|---|---|');
for (const r of [...runs].sort((a, b) => a.rate - b.rate || a.label.localeCompare(b.label))) {
  const t = r.lv.table; if (!t || !t.queues) continue;
  const q = t.queues, b = t.backlog;
  L.push(`| ${r.label} | ${r.rate} | ${v(b.orchOutboxMaxUnpublished)} / ${v(b.orchOutboxMaxOldestAgeSec)} / ${v(q.orchOutboxSlopePerSec)} | ${v(b.invOutboxMaxUnpublished)} / ${v(b.invOutboxMaxOldestAgeSec)} / ${v(q.invOutboxSlopePerSec)} | ${v(q.lagInventoryOrdersMax)} / ${v(q.lagInventoryOrdersSlopePerSec)} | ${v(q.lagOrchestratorInventoryMax)} / ${v(q.lagOrchestratorInventorySlopePerSec)} | ${v(q.waitingMax.PENDING)} / ${v(q.waitingMax.STOCK_RESERVED)} / ${v(q.waitingMax.PAYMENT_PENDING)} | ${v(q.waitingTotalSlopePerSec)} | ${v(q.paymentOpenMax)} / ${v(q.paymentOpenSlopePerSec)} | ${v(q.orchDbPoolAcquiredMax)} / ${v(q.orchDbPoolMax)} |`);
}
L.push('');
L.push('| Run | Target | Machine CPU avg / max % | gateway | orchestrator | inventory | payment | k6 | Docker VM (Postgres, Kafka, Redis) |');
L.push('|---|---|---|---|---|---|---|---|---|');
for (const r of [...runs].sort((a, b) => a.rate - b.rate || a.label.localeCompare(b.label))) {
  const t = r.lv.table; if (!t || !t.cpuCorePct) continue;
  const c = (k) => (t.cpuCorePct[k] ? `${t.cpuCorePct[k].avg} (max ${t.cpuCorePct[k].max})` : 'n/a');
  L.push(`| ${r.label} | ${r.rate} | ${v(t.machine.cpuPctAvgDuring)} / ${v(t.machine.cpuPctMaxDuring)} | ${c('gateway')} | ${c('orchestrator')} | ${c('inventory')} | ${c('payment')} | ${c('k6')} | ${c('dockerVm')} |`);
}
L.push('');
const stageKeys = Object.keys(stages).sort((a, b) => Number(a.split('-L')[1]) - Number(b.split('-L')[1]) || a.localeCompare(b));
if (stageKeys.length) {
  L.push('Per stage (from `orders.order_history`, `scripts/perf/stages.mjs`; p50 / p95 ms):');
  L.push('');
  L.push('| Run-level | Orders | created -> STOCK_RESERVED | STOCK_RESERVED -> PAYMENT_PENDING | PAYMENT_PENDING -> CONFIRMED | created -> CONFIRMED |');
  L.push('|---|---|---|---|---|---|');
  for (const k of stageKeys) {
    const s = stages[k].stages;
    const c = (n) => `${s[n].p50ms} / ${s[n].p95ms}`;
    L.push(`| ${k} | ${stages[k].orders} | ${c('createdToReserved')} | ${c('reservedToPaymentPending')} | ${c('paymentPendingToConfirmed')} | ${c('createdToConfirmed')} |`);
  }
  L.push('');
}
if (bursts.length) {
  const n0 = bursts.find((b) => b.lv.burst)?.lv.burst;
  L.push(`## Burst of ${n0} orders`);
  L.push('');
  L.push(`After the climb: \`perf/k6/burst.js\` via \`scripts/perf.ps1 -Burst ${n0}\`, the same setup as a level (fresh services, the same gateway limits, ${cfg0 ? cfg0.users : 'n/a'} users, own SKUs, payments SUCCESS). One VU per user sends ${cfg0 ? n0 / cfg0.users : 'n/a'} creates with no pause, with reads at the same odds as the levels in between, so every user stays under its burst of 30. Same honest limits as above: one laptop, the load generator on it too, no production claim.`);
  L.push('');
  L.push('(a) first create sent -> last 2xx create received (k6 clock), and accepted orders / that time. (b) first order created -> last order in a final state (database clock), and final orders / that time. (c) per order, created -> first final state. (e) peaks over the whole burst, including the drain after k6 ended.');
  L.push('');
  if (burstSummary?.measured) {
    L.push('| Means over the measured runs | Runs | (a) accept s | (a) orders/s accepted | (b) first create -> all final, s | (b) orders/s end to end | E2E p95 ms | E2E max ms |');
    L.push('|---|---|---|---|---|---|---|---|');
    L.push(`| burst | ${burstSummary.measured} | ${v(burstSummary.acceptSeconds?.mean)} | ${v(burstSummary.acceptedOrdersPerSec?.mean)} | ${v(burstSummary.firstCreatedToAllFinalS?.mean)} | ${v(burstSummary.endToEndOrdersPerSec?.mean)} | ${v(burstSummary.e2eP95?.mean)} | ${v(burstSummary.e2eMax?.mean)} |`);
    L.push('');
  }
  L.push('| Run | Accepted / final | (a) accept s / orders/s | (b) all final s / orders/s | (c) E2E p50 / p95 / p99 / max ms | POST p50 / p95 / p99 / max ms | (d) errors / 429 / requests | Mix create / get / history % | (e) Orch outbox max rows / max age s | (e) Inv outbox max rows / max age s | Lag max inv-orders / orch-inv | Waiting max PENDING / STOCK_RESERVED / PAYMENT_PENDING | Invariants | Free MB before / min during | Memory |');
  L.push('|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|');
  for (const b of bursts) {
    const t = b.lv.table;
    if (!t) { L.push(`| ${b.label} | ${b.lv.status} |  |  |  |  |  |  |  |  |  |  |  |  |  |`); continue; }
    const e = t.endToEnd || {}, c = t.types.create, q = t.queues;
    const inv = Object.entries(b.lv.invariants || {});
    const invTxt = inv.length ? (inv.every(([, x]) => x.ok) ? `I1-I${inv.length} PASS` : `FAIL: ${inv.filter(([, x]) => !x.ok).map(([k]) => k).join(', ')}`) : 'n/a';
    L.push(`| ${b.label} | ${t.ordersAccepted} / ${v(t.ordersFinal)} | ${v(t.acceptSeconds)} / ${v(t.acceptedOrdersPerSec)} | ${v(t.firstCreatedToAllFinalS)} / ${v(t.endToEndOrdersPerSec)} | ${v(e.p50ms)} / ${v(e.p95ms)} / ${v(e.p99ms)} / ${v(e.maxms)} | ${v(c.p50ms)} / ${v(c.p95ms)} / ${v(c.p99ms)} / ${v(c.maxms)} | ${t.errors} / ${t.rateLimited429} / ${t.requests} | ${t.mixPct.create} / ${t.mixPct.get} / ${t.mixPct.history} | ${v(t.backlog.orchOutboxMaxUnpublished)} / ${v(t.backlog.orchOutboxMaxOldestAgeSec)} | ${v(t.backlog.invOutboxMaxUnpublished)} / ${v(t.backlog.invOutboxMaxOldestAgeSec)} | ${v(q.lagInventoryOrdersMax)} / ${v(q.lagOrchestratorInventoryMax)} | ${v(q.waitingMax.PENDING)} / ${v(q.waitingMax.STOCK_RESERVED)} / ${v(q.waitingMax.PAYMENT_PENDING)} | ${invTxt} | ${v(t.memory?.freeMBBefore)} / ${v(t.memory?.freeMBMinDuring)} | ${memMark(t)} |`);
  }
  L.push('');
  L.push('| Run | Machine CPU avg / max % | gateway | orchestrator | inventory | payment | k6 | Docker VM |');
  L.push('|---|---|---|---|---|---|---|---|');
  for (const b of bursts) {
    const t = b.lv.table; if (!t) continue;
    const c = (k) => (t.cpuCorePct[k] ? `${t.cpuCorePct[k].avg} (max ${t.cpuCorePct[k].max})` : 'n/a');
    L.push(`| ${b.label} | ${v(t.machine.cpuPctAvgDuring)} / ${v(t.machine.cpuPctMaxDuring)} | ${c('gateway')} | ${c('orchestrator')} | ${c('inventory')} | ${c('payment')} | ${c('k6')} | ${c('dockerVm')} |`);
  }
  L.push('');
}
const withDisk = [...[...runs].sort((a, b) => a.rate - b.rate || a.label.localeCompare(b.label)), ...bursts].filter((r) => r.lv.diskAtStart);
if (withDisk.length) {
  L.push('## Disk per run');
  L.push('');
  L.push(`Docker's data disk (\`docker_data.vhdx\`) is on C:. A level or burst is not started under ${withDisk[0].lv.minDiskFreeGB} GB free on C: ("not run: disk"), and the climb stops. GB, read by \`perf.ps1\` before and after each run.`);
  L.push('');
  L.push('| Run | C: free GB before / after | Docker disk file GB before / after |');
  L.push('|---|---|---|');
  for (const r of withDisk) L.push(`| ${r.label}${r.lv.rate != null ? ` L${r.lv.rate}` : ''} | ${v(r.lv.diskAtStart.cFreeGB)} / ${v(r.lv.diskAtEnd?.cFreeGB)} | ${v(r.lv.diskAtStart.dockerVhdxGB)} / ${v(r.lv.diskAtEnd?.dockerVhdxGB)} |`);
  L.push('');
}
L.push('<!-- analysis -->');
L.push('');
const notRun = runs.filter((r) => !r.lv.table);
L.push('## Not run');
L.push('');
if (!notRun.length && !bursts.some((x) => !x.lv.table)) L.push('- Every level started here was measured.');
for (const r of notRun) L.push(`- ${r.label} at ${r.rate} req/s: ${r.lv.status}`);
for (const b of bursts.filter((x) => !x.lv.table)) L.push(`- ${b.label} (burst of ${b.lv.burst}): ${b.lv.status}`);
L.push('');
L.push('## What these numbers do NOT say');
L.push('');
L.push('- They are this laptop\'s limit with the load generator on the same machine, not OrderFlow\'s capacity and not a production number. k6\'s own CPU is in the table: every core k6 uses is a core the services do not get.');
L.push('- One Kafka broker, one Postgres, default container settings, inside a Docker VM that shares the host.');
L.push(KNEE_P95_MS != null ? '- Each level ran once: there is no spread between runs and no confidence interval. A second run of the same level could land on the other side of the knee rule.' : '- Two or three runs per level: the spread between runs is in the per-run table; there is no confidence interval.');
L.push('- The samplers cost CPU too (a `docker exec` for psql and the Kafka admin tool every 10 s).');
L.push('');
const analysisFile = join(RAW, 'capacity-analysis', 'analysis.md');
let text = L.join('\n');
if (existsSync(analysisFile)) text = text.replace('<!-- analysis -->', readFileSync(analysisFile, 'utf8').trim());
else text = text.replace('<!-- analysis -->\n\n', '');
writeFileSync(join(ROOT, out), text + '\n');
console.log(`capacity report -> ${out} (knee ${knee?.rate ?? 'not found'}, reference p95 ${ref})`);
