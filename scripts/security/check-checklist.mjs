#!/usr/bin/env node
// Task 25: docs/security-checklist.md may only claim "tested" with a test behind it.
// Checks, for every table row of the checklist:
//   - a row whose Status starts with "tested" cites at least one test name in backticks;
//   - every cited attack/scan name (A1, B2d, G5, ...) exists in docs/security/raw/summary.json
//     (produced by the last .\scripts\dev.ps1 security run) and PASSED there (INFO for G6);
//   - every cited Go test (`TestXxx`) exists as `func TestXxx(` under services/order-orchestrator,
//     and every cited node test (`node: <title>`) exists as a test title in services/*/test.
// Exit 1 on any problem.

import { readFileSync, readdirSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { ROOT } from './lib.mjs';

const md = readFileSync(join(ROOT, 'docs', 'security-checklist.md'), 'utf8');
const summary = JSON.parse(readFileSync(join(ROOT, 'docs', 'security', 'raw', 'summary.json'), 'utf8'));
const byId = new Map(summary.tests.map((t) => [t.id, t]));

function walk(dir, re, out = []) {
  for (const f of readdirSync(dir)) {
    if (f === 'node_modules' || f.startsWith('.')) continue;
    const p = join(dir, f);
    if (statSync(p).isDirectory()) walk(p, re, out);
    else if (re.test(f)) out.push(readFileSync(p, 'utf8'));
  }
  return out;
}
const goSrc = walk(join(ROOT, 'services', 'order-orchestrator'), /_test\.go$/).join('\n');
const nodeSrc = [
  ...walk(join(ROOT, 'services', 'payment-adapter', 'test'), /\.js$/),
  ...walk(join(ROOT, 'services', 'api-identity', 'test'), /\.ts$/),
].join('\n');

const problems = [];
let rows = 0;
let cited = 0;
const ATTACK = /^[A-G]\d+[a-z]?d?\d?$/;
for (const line of md.split(/\r?\n/)) {
  if (!line.startsWith('|') || /^\|\s*-/.test(line) || /^\|\s*(OWASP|Item|#)\b/.test(line)) continue;
  const cells = line.split('|').slice(1, -1).map((c) => c.trim());
  if (cells.length < 4) continue;
  rows++;
  const status = cells[cells.length - 1].toLowerCase();
  const names = [...line.matchAll(/`([^`]+)`/g)].map((m) => m[1]);
  const tests = names.filter((n) => ATTACK.test(n) || /^Test[A-Z]\w+$/.test(n) || n.startsWith('node: '));
  if (status.startsWith('tested') && tests.length === 0) problems.push(`row "${cells[0]}" says tested but cites no test`);
  for (const n of tests) {
    cited++;
    if (ATTACK.test(n)) {
      const t = byId.get(n);
      if (!t) problems.push(`${n}: not in the last run (docs/security/raw/summary.json)`);
      else if (t.result !== 'PASS' && !(t.result === 'INFO' && n === 'G6')) problems.push(`${n}: ${t.result} in the last run`);
    } else if (n.startsWith('Test')) {
      if (!new RegExp(`func ${n}\\(`).test(goSrc)) problems.push(`${n}: no such Go test`);
    } else {
      const title = n.slice(6);
      if (!nodeSrc.includes(`'${title}'`) && !nodeSrc.includes(`"${title}"`) && !nodeSrc.includes(`\`${title}\``)) problems.push(`${n}: no such node test title`);
    }
  }
}
console.log(`checklist: ${rows} rows, ${cited} test references checked, ${problems.length} problems`);
for (const p of problems) console.log(`  ${p}`);
process.exit(problems.length || rows === 0 ? 1 : 0);
