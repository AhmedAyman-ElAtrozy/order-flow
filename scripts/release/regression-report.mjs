// Task 31: generate docs/release/regression-report.md from docs/release/raw/ ONLY.
// Inputs: steps/<step>.json (written by scripts/regression.ps1: status, exit code, duration, free
// memory) and each step's raw console output (counts are parsed from it). Repeated runs of the
// fast suites (tags run2, run3) form the flaky-test table.
//
//   node scripts/release/regression-report.mjs
import { existsSync, readFileSync, readdirSync, writeFileSync } from 'node:fs';
import { join, resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..');
const RAW = join(ROOT, 'docs', 'release', 'raw');
const OUT = join(ROOT, 'docs', 'release', 'regression-report.md');
const read = (rel) => (existsSync(join(RAW, rel)) ? readFileSync(join(RAW, rel), 'utf8').replace(/^﻿/, '') : '');
const steps = readdirSync(join(RAW, 'steps')).filter((n) => n.endsWith('.json'))
  .map((n) => JSON.parse(readFileSync(join(RAW, 'steps', n), 'utf8').replace(/^﻿/, '')));
const byName = Object.fromEntries(steps.map((s) => [s.name, s]));
const last = (re, text) => { const m = [...text.matchAll(re)]; return m.length ? m[m.length - 1] : null; };

// Per-suite counts from the raw console output. Each returns a short string or ''.
function counts(step, text) {
  const base = step.replace(/-run\d+$/, '');
  if (base === 'go-gofmt') return `${text.split(/\r?\n/).filter((l) => l.trim()).length} unformatted files`;
  if (base === 'go-vet') return text.trim() ? `${text.trim().split(/\r?\n/).length} output lines` : 'no findings';
  if (base === 'go-test') {
    const ok = (text.match(/^ok\s/gm) || []).length;
    const fail = (text.match(/^(FAIL|--- FAIL)/gm) || []).length;
    const none = (text.match(/\[no test files\]/g) || []).length;
    const seeds = (text.match(/-test\.shuffle \d+/g) || []).length;
    return `${ok} packages ok, ${fail} FAIL lines, ${none} without tests${seeds ? `; shuffle seeds printed: ${seeds}` : ''}`;
  }
  if (base === 'go-race') {
    const m = last(/^race summary: (.*)$/gm, text);
    return m ? `-race in golang:1.26 (Linux container): ${m[1].trim()}` : 'no race summary line';
  }
  if (base === 'gateway') {
    const t = last(/Tests:\s+(.*?)\s*$/gm, text);
    const s = last(/Test Suites:\s+(.*?)\s*$/gm, text);
    return [s && `suites: ${s[1]}`, t && `tests: ${t[1]}`].filter(Boolean).join('; ');
  }
  if (base === 'adapter') {
    const g = (k) => { const m = last(new RegExp(`(?:^|[^\\w])${k} (\\d+)\\s*$`, 'gm'), text); return m ? m[1] : '?'; };
    return `tests ${g('tests')}, pass ${g('pass')}, fail ${g('fail')}, skipped ${g('skipped')}`;
  }
  if (base === 'inventory') {
    const m = last(/Tests run: (\d+), Failures: (\d+), Errors: (\d+), Skipped: (\d+)\s*$/gm, text);
    return m ? `tests run ${m[1]}, failures ${m[2]}, errors ${m[3]}, skipped ${m[4]}` : '';
  }
  if (base === 'contracts') { const m = last(/^Result: (.*)$/gm, text); return m ? m[1].trim() : ''; }
  if (base === 'verify') { const m = last(/RESULT: (.*)$/gm, text); return m ? m[1].trim() : ''; }
  if (base === 'e2e') {
    const rows = [...read('e2e-results.md').matchAll(/^\| (E\d+|INV) \| [^|]* \| (\w[\w :()]*?) \|/gm)];
    const pass = rows.filter((r) => r[2] === 'PASS').length;
    return `${rows.length} rows (E1-E11 + invariants), ${pass} PASS, ${rows.length - pass} other`;
  }
  if (base === 'security') { const m = last(/\*\*Totals:\*\* (.*?)\.?\s*$/gm, read('security/results.md')); return m ? m[1] : ''; }
  if (base.startsWith('fault-')) {
    const f = base.slice(6);
    const file = readdirSync(join(RAW, 'faults')).find((n) => n.startsWith(`${f}-run`) && n.endsWith('.json'));
    if (!file) return 'no raw result file';
    const j = JSON.parse(readFileSync(join(RAW, 'faults', file), 'utf8').replace(/^﻿/, ''));
    const inv = Object.entries(j.invariants || {}).map(([k, v]) => `${k} ${v.ok ? 'PASS' : 'FAIL'}`).join(', ');
    const ns = j.nothingStuck && typeof j.nothingStuck === 'object'
      ? `${j.nothingStuck.ok} (non-final ${j.nothingStuck.nonFinal})` : j.nothingStuck;
    return `result ${j.result}; idle ${j.idleSeconds} s; nothing stuck ${ns}; ${inv} (faults/${file})`;
  }
  if (base.startsWith('scenario-S')) {
    const s = base.slice(9);
    const rows = [...read(`scenario-results-${s}.md`).matchAll(/^\| (S\w+) \| (\d+) \| (\w+) \|.*?\| ([^|]*) \|\s*$/gm)];
    return rows.map((r) => `${r[1]} run ${r[2]}: ${r[3]}; invariants: ${r[4].trim()}`).join(' / ');
  }
  return '';
}

const order = ['go-gofmt', 'go-vet', 'go-test', 'gateway', 'adapter', 'inventory', 'contracts', 'verify', 'go-race',
  'e2e', 'security', ...['F1', 'F2', 'F3', 'F4', 'F5', 'F6', 'F7'].map((f) => `fault-${f}`), 'scenarios-build',
  ...['S1', 'S2', 'S3', 'S3b', 'S4', 'S5', 'S6', 'S7', 'S8'].map((s) => `scenario-${s}`)];
const derived = {}; // computed counts, also written to raw/derived-counts.json (reproducible from the raw files)
const countsOf = (name, text) => (derived[name] = counts(name, text));
const main = order.map((n) => byName[n]).filter(Boolean);
const missing = order.filter((n) => !byName[n]);
// Task 37: a step rerun after a fix (`regression.ps1 -Only <step> -Tag rerunN`) is listed right
// below the step it reruns; the failed record stays in the table.
const rerunsOf = (n) => steps.filter((s) => new RegExp(`^${n}-rerun\\d+$`).test(s.name)).sort((a, b) => a.name.localeCompare(b.name));
const withReruns = main.flatMap((s) => [s, ...rerunsOf(s.name)]);
const reruns = withReruns.filter((s) => !main.includes(s));

const L = [];
L.push('# Regression report (Task 31)');
L.push('');
L.push('Generated by `scripts/release/regression-report.mjs` from `docs/release/raw/` only (`steps/*.json` written by `scripts/regression.ps1`, counts parsed from each step\'s raw output). Do not edit by hand. `scripts/release/check-numbers.mjs` checks that every number in the tables appears in a raw file.');
L.push('');
const env = existsSync(join(RAW, 'env.json')) ? JSON.parse(read('env.json')) : null;
if (env) {
  L.push(`Machine: ${env.cpuModel}, ${env.physicalCores} cores / ${env.logicalCores} threads, ${env.totalRamMB} MB RAM, ${env.freeRamMB} MB free when recorded; Docker VM limit ${env.dockerVmMemTotalMB} MB; ${env.os}. Commit \`${env.gitCommit}\` (env capture \`raw/env.json\`).`);
  L.push('');
}
const pass = main.filter((s) => s.status === 'PASS').length;
const fail = main.filter((s) => s.status === 'FAIL').length;
const notRun = main.filter((s) => `${s.status}`.startsWith('not run'));
L.push(`**Steps: ${main.length} run records, ${pass} PASS, ${fail} FAIL, ${notRun.length} not run.** A memory refusal is retried once at the end of the run; the retry overwrites the step's record.`);
L.push('');
if (reruns.length) {
  L.push(`**Reruns after a fix (${reruns.length}):** ${reruns.map((s) => `${s.name} ${s.status}`).join(', ')}. Each is listed below the step it reruns; the original record is kept.`);
  L.push('');
}
L.push('## Per suite');
L.push('');
L.push('Each step record carries its own start date (UTC): a step rerun later (Task 37: the scenarios, 2026-12-14) replaces only its own row.');
L.push('');
L.push('| Step | Run date (UTC) | Result | Counts (from the raw output) | Duration, s | Free MB before / after | Raw |');
L.push('|---|---|---|---|---|---|---|');
for (const s of withReruns) {
  const text = read(s.raw);
  L.push(`| ${s.name} | ${String(s.startedAt || '').slice(0, 10)} | ${s.status} | ${countsOf(s.name, text) || ''} | ${s.durationS ?? ''} | ${s.freeMBBefore} / ${s.freeMBAfter ?? ''} | \`raw/${s.raw}\` |`);
}
L.push('');
if (missing.length) { L.push(`Not in this run (no step record): ${missing.join(', ')}.`); L.push(''); }

L.push('## Invariants I1-I9 self-test after each seeded step');
L.push('');
L.push('`check-invariants.ps1 -SelfTest` for every prefix the step created: it plants violations, requires the matching invariant to FAIL, restores the data and requires all to PASS again.');
L.push('');
L.push('| Step | Prefix | Self-test | Tampers caught | Tampers skipped (no sample in the run) | Raw |');
L.push('|---|---|---|---|---|---|');
for (const s of withReruns) for (const t of s.selfTests || []) {
  const txt = read(t.raw);
  const caught = (txt.match(/^\s+\[PASS\] .* is (caught|listed) by/gm) || []).length;
  const skipped = (txt.match(/^\s+\[SKIP\] (.*)$/gm) || []).map((l) => l.replace(/^\s+\[SKIP\] /, '').replace(/\|/g, '/').trim());
  // The verdict is read from the raw output (the last self-test run on that prefix), not the step record.
  const verdict = /^SELF-TEST: PASS/m.test(txt) ? 'PASS' : /^SELF-TEST: FAIL/m.test(txt) ? 'FAIL' : 'no verdict';
  L.push(`| ${s.name} | \`${t.prefix}\` | ${verdict} | ${caught} | ${skipped.length ? skipped.join('; ') : 'none'} | \`raw/${t.raw}\` |`);
}
L.push('');

L.push('## Flaky-test check (fast suites, three runs each)');
L.push('');
L.push('Run 1 is the main run above; runs 2 and 3 are `regression.ps1 -Only go-test,gateway,adapter -Tag run2|run3`. A test that failed in one run and passed in another is a flaky defect.');
L.push('');
L.push('| Suite | Run 1 | Run 2 | Run 3 | Failing test names (any run) |');
L.push('|---|---|---|---|---|');
for (const suite of ['go-test', 'gateway', 'adapter']) {
  const runs = [byName[suite], byName[`${suite}-run2`], byName[`${suite}-run3`]];
  const failing = new Set();
  for (const r of runs.filter(Boolean)) {
    const t = read(r.raw);
    for (const m of t.matchAll(/--- FAIL: (\S+)/g)) failing.add(m[1]);
    for (const m of t.matchAll(/^\s*● (.+?)\s*$/gm)) failing.add(m[1]);
    for (const m of t.matchAll(/^not ok \d+ - (.+)$/gm)) failing.add(m[1]);
    for (const m of t.matchAll(/^\s*✖ (.+?) \(\d/gm)) failing.add(m[1]); // node --test spec reporter
  }
  const cell = (r) => (r ? `${r.status}: ${countsOf(r.name, read(r.raw))}` : 'not run');
  L.push(`| ${suite} | ${cell(runs[0])} | ${cell(runs[1])} | ${cell(runs[2])} | ${[...failing].join(', ') || 'none'} |`);
}
L.push('');
L.push('## Not run, and why');
L.push('');
if (!notRun.length && !missing.length) L.push('- Nothing in the step list was left unrun.');
for (const s of notRun) L.push(`- ${s.name}: ${s.status}`);
for (const n of missing) L.push(`- ${n}: no step record in this run`);
const extra = read('not-run.md').trim();
if (extra) L.push(extra);
L.push('');
writeFileSync(join(RAW, 'derived-counts.json'), JSON.stringify(derived, null, 2));
writeFileSync(OUT, L.join('\n'));
console.log(`regression report -> ${OUT}`);
