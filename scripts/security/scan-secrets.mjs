#!/usr/bin/env node
// Task 25 (G): simple secret scan of the tracked tree AND of every line ever added in git
// history (git log -p --all). Rules:
//   private-key     a PEM private key block
//   jwt             a header.payload.signature token starting with eyJ
//   env-value       a value from the local .env (secret-like keys) anywhere in git; and a
//                   synthetic dev value from .env.example anywhere OTHER than .env.example
//   assignment      password/secret/token/apikey assigned a quoted literal of 12+ chars
//   high-entropy    a 32+ char base64/hex-like word with Shannon entropy >= 4.5 bits/char
// Lock files (package-lock.json, go.sum) are skipped: their integrity hashes are high
// entropy by design. Every hit must be explained in scripts/security/secret-allowlist.json
// (rule + file + reason) or the scan fails. Output never contains a secret: a 6-char prefix.
//
//   node scripts/security/scan-secrets.mjs --out docs/security/raw/scan-secrets.json

import { execFileSync } from 'node:child_process';
import { readFileSync, writeFileSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { ROOT } from './lib.mjs';

const outIdx = process.argv.indexOf('--out');
const out = outIdx > 0 ? process.argv[outIdx + 1] : null;

function parseDotEnv(path) {
  const o = {};
  if (!existsSync(path)) return o;
  for (const line of readFileSync(path, 'utf8').split(/\r?\n/)) {
    const m = /^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$/.exec(line);
    if (m) o[m[1]] = m[2].trim();
  }
  return o;
}
const secretKey = (k) => /PASSWORD|SECRET|TOKEN/.test(k);
const example = parseDotEnv(join(ROOT, '.env.example'));
const local = parseDotEnv(join(ROOT, '.env'));
const needles = [];
for (const [k, v] of Object.entries(local)) {
  if (secretKey(k) && v.length >= 8 && example[k] !== v) needles.push({ rule: 'env-value', key: k, value: v, anywhere: true });
}
for (const [k, v] of Object.entries(example)) {
  if (secretKey(k) && v.length >= 8) needles.push({ rule: 'env-value', key: k, value: v, anywhere: false });
}

const SKIP = /(^|\/)(package-lock\.json|go\.sum|mvnw(\.cmd)?)$|\.(png|jpg|ico|jar)$/;
const rules = [
  ['private-key', /-----BEGIN [A-Z ]*PRIVATE KEY-----/],
  ['jwt', /eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}/],
  ['assignment', /(password|passwd|secret|token|api[_-]?key)["']?\s*[:=]\s*["'`]([^"'`\s]{12,})["'`]/i],
];
function entropy(s) {
  const f = {};
  for (const c of s) f[c] = (f[c] ?? 0) + 1;
  return Object.values(f).reduce((h, n) => h - (n / s.length) * Math.log2(n / s.length), 0);
}
const WORD = /[A-Za-z0-9+/_=-]{32,}/g;

function scanLine(line, file, where, at, hits) {
  if (SKIP.test(file)) return;
  for (const n of needles) {
    if (!line.includes(n.value)) continue;
    if (!n.anywhere && file === '.env.example') continue;
    hits.push({ where, file, at, rule: n.anywhere ? 'env-value (local .env)' : `env-value (.env.example ${n.key})`, prefix: n.value.slice(0, 6) });
  }
  for (const [rule, re] of rules) {
    const m = re.exec(line);
    if (m) hits.push({ where, file, at, rule, prefix: (m[2] ?? m[0]).slice(0, 6) });
  }
  for (const w of line.match(WORD) ?? []) {
    if (/^[0-9a-f-]+$/i.test(w) && w.length <= 40) continue; // commit SHAs and UUID runs
    if (/^[A-Za-z]+$/.test(w)) continue;                     // long identifiers
    if (w.includes('/') && /^[\w./-]+$/.test(w) && !/[0-9]{3}/.test(w)) continue; // paths
    if (entropy(w) >= 4.5) hits.push({ where, file, at, rule: 'high-entropy', prefix: w.slice(0, 6) });
  }
}

// ---- self-test: the rules must catch planted samples (negative control) ----------------------
{
  const planted = [];
  const fakeJwt = ['eyJhbGciOiJSUzI1NiJ9', 'eyJzdWIiOiJ4eXoxMjM0NTYifQ', 'c2lnbmF0dXJlLWJ5dGVz'].join('.');
  scanLine('-----BEGIN RSA PRIVATE' + ' KEY-----', 'x.txt', 'selftest', 1, planted);
  scanLine(`token = ${fakeJwt}`, 'x.txt', 'selftest', 2, planted);
  scanLine('const apiKey = "Zx81Qp0vLm3Rt7Yb2Nc6Wd4Ke9Ha5Uf1"', 'x.txt', 'selftest', 3, planted);
  if (needles[0]) scanLine(`leak ${needles[0].value} here`, 'x.txt', 'selftest', 4, planted);
  const got = new Set(planted.map((h) => h.rule.split(' ')[0]));
  const want = ['private-key', 'jwt', 'assignment', 'high-entropy', ...(needles[0] ? ['env-value'] : [])];
  const missing = want.filter((w) => !got.has(w));
  if (missing.length) { console.error(`scanner self-test FAILED: planted ${missing.join(', ')} not detected`); process.exit(2); }
  console.log(`scanner self-test: planted ${want.join(', ')} all detected`);
}

// ---- tracked tree --------------------------------------------------------------------------
const hits = [];
const files = execFileSync('git', ['ls-files'], { cwd: ROOT, encoding: 'utf8' }).split('\n').filter(Boolean);
let treeLines = 0;
for (const f of files) {
  if (SKIP.test(f)) continue;
  let text;
  try { text = readFileSync(join(ROOT, f), 'utf8'); } catch { continue; }
  if (text.includes('\u0000')) continue;
  text.split('\n').forEach((l, i) => { treeLines++; scanLine(l, f, 'tree', i + 1, hits); });
}

// ---- history: every added line of every commit ----------------------------------------------
const log = execFileSync('git', ['log', '-p', '--all', '--no-color', '--format=commit %H'], { cwd: ROOT, encoding: 'utf8', maxBuffer: 512 * 1024 * 1024 });
let commit = '';
let file = '';
let histLines = 0;
let commits = 0;
for (const l of log.split('\n')) {
  if (l.startsWith('commit ')) { commit = l.slice(7, 19); commits++; continue; }
  if (l.startsWith('+++ ')) { file = l.replace(/^\+\+\+ (b\/)?/, ''); continue; }
  if (l.startsWith('+') && !l.startsWith('+++')) { histLines++; scanLine(l.slice(1), file, 'history', commit, hits); }
}

// ---- explanations ------------------------------------------------------------------------------
const allowFile = join(ROOT, 'scripts', 'security', 'secret-allowlist.json');
const allow = existsSync(allowFile) ? JSON.parse(readFileSync(allowFile, 'utf8')) : [];
const explained = [];
const unexplained = [];
for (const h of hits) {
  const a = allow.find((x) => x.rule === h.rule && new RegExp(x.file).test(h.file) && (!x.prefix || x.prefix === h.prefix));
  if (a) explained.push({ ...h, reason: a.reason });
  else unexplained.push(h);
}
// collapse: one tree hit per (file, rule, prefix) is enough to read; history repeats the same lines
const key = (h) => `${h.where}|${h.file}|${h.rule}|${h.prefix}`;
const uniq = (arr) => [...new Map(arr.map((h) => [key(h), h])).values()];
const result = {
  scannedAt: new Date().toISOString(),
  trackedFiles: files.length,
  treeLines,
  commits,
  historyAddedLines: histLines,
  rules: [...rules.map(([r]) => r), 'env-value', 'high-entropy'],
  hitsTotal: hits.length,
  explained: uniq(explained),
  unexplained: uniq(unexplained),
  result: unexplained.length === 0 ? 'PASS' : 'FAIL',
};
if (out) writeFileSync(out, JSON.stringify(result, null, 2));
console.log(`secret scan: ${files.length} tracked files (${treeLines} lines), ${commits} commits (${histLines} added lines): ${hits.length} hits, ${result.explained.length} distinct explained, ${result.unexplained.length} distinct unexplained -> ${result.result}`);
for (const h of result.unexplained.slice(0, 40)) console.log(`  ${h.where} ${h.file}:${h.at} ${h.rule} (${h.prefix}...)`);
process.exit(result.result === 'PASS' ? 0 : 1);
