// Task 29/30: every number in the TABLES of a perf report must appear in the raw data.
// Reads the report's table rows (lines starting with "|"), takes every numeric token, and looks
// it up as a JSON number in the raw files of the given labels (docs/perf/raw/<label>/*.json and
// *.jsonl). Exit 1 with the list of numbers that have no source.
//
//   node scripts/perf/check-numbers.mjs <report.md> <label> [<label> ...]
import { readFileSync, readdirSync } from 'node:fs';
import { join, resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..');
const [report, ...labels] = process.argv.slice(2);
if (!report || labels.length === 0) { console.error('usage: check-numbers.mjs <report.md> <label>...'); process.exit(2); }

const known = new Set();
function collect(v) {
  if (typeof v === 'number') known.add(String(v));
  else if (typeof v === 'string') for (const m of v.matchAll(/-?\d+(?:\.\d+)?/g)) known.add(String(Number(m[0])));
  else if (Array.isArray(v)) v.forEach(collect);
  else if (v && typeof v === 'object') Object.values(v).forEach(collect);
}
for (const label of labels) {
  const dir = join(ROOT, 'docs', 'perf', 'raw', label);
  for (const f of readdirSync(dir)) {
    const text = readFileSync(join(dir, f), 'utf8');
    if (f.endsWith('.json')) collect(JSON.parse(text));
    else if (f.endsWith('.jsonl')) text.split(/\r?\n/).filter((l) => l.startsWith('{')).forEach((l) => collect(JSON.parse(l)));
  }
}

// table rows only; a header row (the line right above a |---| separator) is labels, not data
const lines = readFileSync(join(ROOT, report), 'utf8').split(/\r?\n/);
const sep = (l) => /^\|[-| ]+\|$/.test(l);
const rows = lines.filter((l, i) => l.startsWith('|') && !sep(l) && !(i + 1 < lines.length && sep(lines[i + 1])));
const missing = [];
let checked = 0;
for (const row of rows) {
  const cells = row.split('|').slice(1, -1);
  const label = cells[0];
  for (const cell of cells.slice(1)) {
    // commit SHAs and version strings are text, not measurements
    if (/`[0-9a-f]{40}`|version|JDK|Go go|Node v|k6\.exe|PostgreSQL|apache\/kafka|redis:/.test(cell)) continue;
    for (const m of cell.matchAll(/-?\d+(?:\.\d+)?/g)) {
      checked++;
      if (!known.has(String(Number(m[0])))) missing.push(`${label.trim()}: ${m[0]}`);
    }
  }
}
if (missing.length) {
  console.log(`check-numbers: ${checked} numbers in tables, ${missing.length} WITHOUT a source in raw data:`);
  for (const x of missing) console.log('  ' + x);
  process.exit(1);
}
console.log(`check-numbers: ${checked} numbers in the tables of ${report}, all found in docs/perf/raw/{${labels.join(',')}} -> PASS`);
