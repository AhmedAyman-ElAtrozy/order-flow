// Task 33: the runbook's automatic-recovery table, generated from the fault raw files ONLY.
// Reads docs/faults/raw/F<n>-run1.json (Week 5) and docs/release/raw/faults/F<n>-run31.json
// (Task 31 regression), writes the table between the markers in docs/runbook.md:
//   <!-- recovery-limits:start --> ... <!-- recovery-limits:end -->
// "Idle after" is the faults harness's idleSeconds: from the end of the fault (the service back,
// or the injection done) until no order of the run is non-final, both outboxes are drained and
// both consumer groups are at lag 0, twice in a row (scripts/faults.ps1, Wait-Idle).
//
//   node scripts/release/recovery-limits.mjs
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { join, resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..');
const load = (p) => (existsSync(join(ROOT, p)) ? JSON.parse(readFileSync(join(ROOT, p), 'utf8').replace(/^﻿/, '')) : null);
const WHAT = {
  F1: 'Kafka broker stopped mid-burst, then started',
  F2: 'Postgres stopped with payments in flight, then started',
  F3: 'Redis stopped (rate limit and cache)',
  F4: 'Payment adapter killed with callbacks pending, restarted',
  F5: 'Every outbox row of the run re-sent (duplicates on the topics)',
  F6: 'A second Orchestrator (and, in run 31, a second Inventory) on the same database and groups',
  F7: 'A poison record on each topic (to the DLQ)',
};
const rows = [];
for (const f of Object.keys(WHAT)) {
  const a = load(`docs/faults/raw/${f}-run1.json`);
  const b = load(`docs/release/raw/faults/${f}-run31.json`);
  const cell = (j) => (j ? `${j.result}, ${j.idleSeconds} s` : 'not run');
  // The invariants each run actually checked (Week 5 run 1 predates I9), and whether all passed.
  const invOf = (j) => {
    if (!j) return 'not run';
    const ids = Object.keys(j.invariants || {}).sort((x, y) => Number(x.slice(1)) - Number(y.slice(1)));
    const ok = Object.values(j.invariants || {}).every((v) => v.ok);
    return ids.length ? `${ids[0]}-${ids[ids.length - 1]} ${ok ? 'PASS' : 'FAIL'}` : 'none recorded';
  };
  rows.push(`| ${f} | ${WHAT[f]} | ${cell(a)} | ${cell(b)} | run 1: ${invOf(a)}; run 31: ${invOf(b)} | \`docs/faults/raw/${f}-run1.json\`, \`docs/release/raw/faults/${f}-run31.json\` |`);
}
const table = [
  '| Fault | Injected | Week 5 run 1: result, idle after | Task 31 run 31: result, idle after | Invariants | Raw |',
  '|---|---|---|---|---|---|',
  ...rows,
].join('\n');
const path = join(ROOT, 'docs', 'runbook.md');
const doc = readFileSync(path, 'utf8');
const start = '<!-- recovery-limits:start -->';
const end = '<!-- recovery-limits:end -->';
if (!doc.includes(start) || !doc.includes(end)) { console.error('markers missing in docs/runbook.md'); process.exit(1); }
const before = doc.slice(0, doc.indexOf(start) + start.length);
const after = doc.slice(doc.indexOf(end));
writeFileSync(path, `${before}\n${table}\n${after}`);
console.log(`recovery-limits: ${rows.length} rows -> docs/runbook.md`);
