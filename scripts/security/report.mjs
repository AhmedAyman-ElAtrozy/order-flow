#!/usr/bin/env node
// Task 25: builds docs/security/raw/summary.json and docs/security/results.md from the raw
// files in docs/security/raw (nothing typed by hand: every number comes from those files).
// It also runs F1, the leakage check over EVERY error response the attack phases saw:
// no stack traces, framework names, SQL text, file paths or upstream bodies, the contract
// error shape only, and no X-Powered-By header.

import { readFileSync, writeFileSync, existsSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { ROOT } from './lib.mjs';

const RAW = join(ROOT, 'docs', 'security', 'raw');
const read = (f) => (existsSync(join(RAW, f)) ? JSON.parse(readFileSync(join(RAW, f), 'utf8')) : null);

const phases = ['main', 'payments', 'down', 'limits'].map((p) => read(`attacks-${p}.json`)).filter(Boolean);
const tests = phases.flatMap((p) => p.results);
const aborted = phases.filter((p) => p.aborted).map((p) => `${p.phase}: ${p.aborted}`);
const errors = phases.flatMap((p) => p.errorResponses.map((e) => ({ ...e, phase: p.phase })));

// ---- F1: leakage ------------------------------------------------------------------------------
const leakRules = [
  ['stack trace', /\bat [\w$.<>]+ \(|\n\s+at |goroutine \d+|\.(go|ts|js|java|kt):\d+/],
  ['framework or library name', /nestjs|express|spring|whitelabel|tomcat|undici|pgx|node-postgres|jackson|hibernate|java\.|org\.springframework|net\/http/i],
  ['SQL text', /SQLSTATE|syntax error at|relation "|duplicate key|violates|pq: |select .* from|insert into/i],
  ['file path', /[A-Za-z]:\\|\/home\/|\/usr\/|\/var\/|node_modules|\/src\//],
  ['exception text', /Exception|TypeError|ReferenceError|panic:/],
];
const leaks = [];
let wrongShape = 0;
let poweredBy = 0;
for (const e of errors) {
  for (const [rule, re] of leakRules) if (re.test(e.text)) leaks.push({ tag: e.tag, status: e.status, rule });
  let j = null;
  try { j = JSON.parse(e.text); } catch { /* not JSON */ }
  const keys = j && typeof j === 'object' ? Object.keys(j).sort().join(',') : '';
  if (keys !== 'correlationId,error,message') { wrongShape++; leaks.push({ tag: e.tag, status: e.status, rule: `body is not exactly {error,message,correlationId} (keys: ${keys || 'not JSON'})` }); }
  if (e.poweredBy) { poweredBy++; leaks.push({ tag: e.tag, status: e.status, rule: `X-Powered-By: ${e.poweredBy}` }); }
}
const byStatus = {};
for (const e of errors) byStatus[e.status] = (byStatus[e.status] ?? 0) + 1;
tests.push({
  id: 'F1', phase: 'report', title: 'no stack trace, framework name, SQL text, file path or upstream body in any 4xx/5xx; contract shape only; no X-Powered-By',
  expected: '0 leaks', seen: `${leaks.length} leaks in ${errors.length} error responses`, result: leaks.length === 0 && errors.length > 0 ? 'PASS' : 'FAIL',
  evidence: `statuses ${JSON.stringify(byStatus)}`,
});

// ---- G ------------------------------------------------------------------------------------------
const sec = read('scan-secrets.json');
if (sec) tests.push({ id: 'G1', phase: 'scan', title: 'secrets in the tracked tree and in every added line of git history', expected: '0 unexplained hits',
  seen: `${sec.unexplained.length} unexplained, ${sec.explained.length} explained (distinct)`, result: sec.result,
  evidence: `${sec.trackedFiles} files, ${sec.commits} commits, ${sec.historyAddedLines} added lines` });
for (const f of readdirSync(RAW).filter((x) => x.startsWith('scan-logs-'))) {
  const lg = read(f);
  const id = f.includes('e2e') ? 'G2e' : 'G2';
  tests.push({ id, phase: 'scan', title: `service logs (${f.replace(/^scan-logs-|\.json$/g, '')}) contain no JWT, password, secret, token, signature or injection marker; JSON logs stay one object per line`,
    expected: '0 hits, 0 broken lines', seen: `${lg.hits.length} hits, ${lg.nonJsonLines.length} broken lines`, result: lg.result, evidence: `${lg.files.length} files, ${lg.lines} lines` });
}
for (const svc of ['api-identity', 'payment-adapter']) {
  const a = read(`npm-audit-${svc}.json`);
  if (!a) continue;
  const v = a.metadata.vulnerabilities;
  tests.push({ id: svc === 'api-identity' ? 'G3' : 'G4', phase: 'scan', title: `npm audit --omit=dev (${svc})`, expected: '0 high/critical',
    seen: `critical ${v.critical}, high ${v.high}, moderate ${v.moderate}, low ${v.low}`, result: v.high + v.critical === 0 ? 'PASS' : 'FAIL',
    evidence: `${a.metadata.dependencies?.prod ?? '?'} production dependencies` });
}
if (existsSync(join(RAW, 'govulncheck-orchestrator.txt'))) {
  const t = readFileSync(join(RAW, 'govulncheck-orchestrator.txt'), 'utf8');
  const m = /Your code is affected by (\d+) vulnerabilit/.exec(t);
  const n = m ? Number(m[1]) : /No vulnerabilities found/.test(t) ? 0 : -1;
  tests.push({ id: 'G5', phase: 'scan', title: 'govulncheck ./... (orchestrator)', expected: '0 reachable vulnerabilities', seen: n < 0 ? 'unreadable' : `${n} reachable`,
    result: n === 0 ? 'PASS' : 'FAIL', evidence: (t.trim().split('\n').pop() ?? '').slice(0, 160) });
}
if (existsSync(join(RAW, 'maven-dependency-tree-inventory.txt'))) {
  const t = readFileSync(join(RAW, 'maven-dependency-tree-inventory.txt'), 'utf8');
  const n = t.split('\n').filter((l) => /:(compile|runtime)/.test(l)).length;
  tests.push({ id: 'G6', phase: 'scan', title: 'Maven dependency tree listed (inventory); NO vulnerability scanner run', expected: 'listed', seen: `${n} compile/runtime artifacts`,
    result: n > 0 ? 'INFO' : 'FAIL', evidence: 'accepted risk: see docs/security-checklist.md' });
}

const timing = phases.find((p) => p.timing)?.timing;
const summary = { generatedAt: new Date().toISOString(), aborted, tests, leaks, timing,
  totals: { pass: tests.filter((t) => t.result === 'PASS').length, fail: tests.filter((t) => t.result === 'FAIL').length, info: tests.filter((t) => t.result === 'INFO').length } };
writeFileSync(join(RAW, 'summary.json'), JSON.stringify(summary, null, 2));

// ---- markdown -------------------------------------------------------------------------------------
const esc = (s) => String(s).replace(/\|/g, '\\|').replace(/\r?\n/g, ' ');
const groups = { A: 'A. Cross-user access (BOLA/IDOR)', B: 'B. Role escalation and token forgery', C: 'C. Mass assignment and injection',
  D: 'D. Forged service calls', E: 'E. Abuse', F: 'F. Information leakage', G: 'G. Secrets hygiene and dependencies' };
let md = `# Security test results (Task 25)\n\nGenerated by \`scripts/security/report.mjs\` from \`docs/security/raw/*.json\` on ${summary.generatedAt.slice(0, 10)}. Do not edit by hand: rerun \`.\\scripts\\dev.ps1 security\`.\n\n`;
md += `**Totals:** ${summary.totals.pass} PASS, ${summary.totals.fail} FAIL, ${summary.totals.info} INFO.`;
if (aborted.length) md += ` **Aborted phases:** ${aborted.join('; ')}.`;
md += '\n\nA test name ending in `d` is the same attack sent **directly to the Orchestrator port** (127.0.0.1:8080) instead of through the gateway.\n';
for (const [g, title] of Object.entries(groups)) {
  const rows = tests.filter((t) => t.id.startsWith(g));
  if (!rows.length) continue;
  md += `\n## ${title}\n\n| Test | Attack | Expected | Seen | Result |\n|---|---|---|---|---|\n`;
  for (const t of rows) md += `| \`${t.id}\` | ${esc(t.title)} | ${esc(t.expected)} | ${esc(t.seen)}${t.evidence ? `; ${esc(t.evidence)}` : ''} | ${t.result} |\n`;
}
if (timing) {
  md += `\n## E5 login timing (milliseconds, from \`attacks-main.json\`)\n\n| Case | n | min | p50 | p90 | max | mean |\n|---|---|---|---|---|---|---|\n`;
  for (const [k, v] of [['wrong password, real user', timing.wrongPassword], ['unknown user', timing.unknownUser]]) {
    md += `| ${k} | ${v.n} | ${v.min} | ${v.p50} | ${v.p90} | ${v.max} | ${v.mean} |\n`;
  }
  md += `\nMedian difference: ${timing.medianDiffPct}%. One client on the same machine as the server; the numbers show the dummy-hash design holds on this machine, not a statistical proof.\n`;
}
if (leaks.length) {
  md += '\n## F1 leaks found\n\n| Request | Status | Rule |\n|---|---|---|\n';
  for (const l of leaks) md += `| ${esc(l.tag)} | ${l.status} | ${esc(l.rule)} |\n`;
}
writeFileSync(join(ROOT, 'docs', 'security', 'results.md'), md);
console.log(`report: ${summary.totals.pass} PASS, ${summary.totals.fail} FAIL, ${summary.totals.info} INFO -> docs/security/results.md`);
for (const t of tests.filter((x) => x.result === 'FAIL')) console.log(`  FAIL ${t.id} ${t.title}: ${t.seen}`);
process.exit(summary.totals.fail || aborted.length ? 1 : 0);
