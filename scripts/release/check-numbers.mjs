// Release docs: every number in the markdown TABLES of a report must appear in a raw file.
// Same rule as scripts/perf/check-numbers.mjs, for any report and any raw folders.
//
//   node scripts/release/check-numbers.mjs <report.md> <raw dir> [<raw dir> ...]
// Exit 1 if a number has no source. Header and separator rows are skipped; file paths and
// backticked names are skipped (they are references, not measurements).
import { readFileSync, readdirSync, statSync } from 'node:fs';
import { join, resolve } from 'node:path';

const [report, ...dirs] = process.argv.slice(2);
if (!report || !dirs.length) { console.error('usage: check-numbers.mjs <report.md> <raw dir>...'); process.exit(2); }
const files = [];
const walk = (d) => { for (const n of readdirSync(d)) { const p = join(d, n); if (statSync(p).isDirectory()) walk(p); else files.push(p); } };
for (const d of dirs) walk(resolve(d));
const corpus = files.map((f) => readFileSync(f, 'utf8')).join('\n');
const has = (n) => new RegExp(`(^|[^0-9.])${n.replace('.', '\\.')}([^0-9]|$)`).test(corpus);

const lines = readFileSync(report, 'utf8').split(/\r?\n/);
let checked = 0;
const missing = [];
for (let i = 0; i < lines.length; i++) {
  const l = lines[i];
  if (!l.startsWith('|')) continue;
  if (/^\|[-| ]+\|$/.test(l)) continue; // separator
  if (i + 1 < lines.length && /^\|[-| ]+\|$/.test(lines[i + 1])) continue; // header row
  const cells = l.split('|').slice(1, -1).map((c) => c.replace(/`[^`]*`/g, ' ').replace(/\b[\w./-]+\.(txt|json|md|ps1|mjs|go|java)\b/g, ' '));
  for (const c of cells) {
    for (const m of c.matchAll(/(?<![\w.-])(\d+(?:\.\d+)?)(?![\w.])/g)) {
      checked++;
      if (!has(m[1])) missing.push(`line ${i + 1}: ${m[1]}`);
    }
  }
}
if (missing.length) {
  console.log(`check-numbers: ${checked} numbers in tables, ${missing.length} WITHOUT a source in raw data:`);
  for (const m of missing) console.log(`  ${m}`);
  process.exit(1);
}
console.log(`check-numbers: ${checked} numbers in the tables of ${report}, all found in ${dirs.join(', ')} -> PASS`);
