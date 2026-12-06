#!/usr/bin/env node
// Task 25 (G) / Task 27: log hygiene. Scans every service log file in a directory for
//   - the dev secrets themselves (callback secret, service token, every password in .env),
//   - JWTs (header.payload.signature starting with eyJ), Bearer values, private key blocks,
//   - callback signatures (64 lowercase hex characters) and X-OF-Signature / X-Service-Token values,
//   - injection markers from the attack catalogue (INJECTED-...),
// and checks that every line of a JSON-logging service parses as one JSON object (a CR/LF
// injected through a header would split a line and break that).
//
//   node scripts/security/scan-logs.mjs --dir <logs dir> [--dir <another>] --out <json>
//
// The output never contains a secret: a hit is reported as file, line number, rule and a
// 6-character prefix.

import { readdirSync, readFileSync, statSync, writeFileSync, existsSync } from 'node:fs';
import { basename, join } from 'node:path';
import { readDevEnv } from './lib.mjs';

const dirs = [];
let out = null;
for (let i = 2; i < process.argv.length; i++) {
  if (process.argv[i] === '--dir') dirs.push(process.argv[++i]);
  else if (process.argv[i] === '--out') out = process.argv[++i];
}
if (!dirs.length) { console.error('usage: scan-logs.mjs --dir <dir> [--out file]'); process.exit(2); }

const env = readDevEnv();
const secretKeys = Object.keys(env).filter((k) => /PASSWORD|SECRET|TOKEN/.test(k) && env[k].length >= 8);
const needles = secretKeys.map((k) => ({ rule: `secret value ${k}`, value: env[k] }));
const patterns = [
  ['jwt', /eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]*/],
  ['bearer value', /Bearer\s+[A-Za-z0-9_\-.]{16,}/],
  ['private key block', /-----BEGIN [A-Z ]*PRIVATE KEY-----/],
  ['hmac signature (64 hex)', /(?<![0-9a-f])[0-9a-f]{64}(?![0-9a-f])/],
  ['signature/token header value', /(x-of-signature|x-service-token)["']?\s*[:=]\s*["']?[^"',\s}]{8,}/i],
  ['injection marker', /INJECTED-[0-9a-f]{8}/],
];
// Services that log JSON lines: all four since Task 27 (Inventory uses Spring Boot structured
// logging).
const jsonServices = /^(gateway|orchestrator|payment|inventory)/;

const files = [];
for (const d of dirs) {
  if (!existsSync(d)) continue;
  for (const f of readdirSync(d)) {
    const p = join(d, f);
    if (statSync(p).isFile() && /\.log$/.test(f)) files.push(p);
  }
}

const hits = [];
const nonJson = [];
let lines = 0;
for (const f of files) {
  const text = readFileSync(f, 'utf8');
  const name = basename(f);
  const isJson = jsonServices.test(name) && !name.includes('.err.');
  text.split('\n').forEach((line, i) => {
    if (line === '' || line === '\r') return;
    lines++;
    for (const n of needles) if (line.includes(n.value)) hits.push({ file: name, line: i + 1, rule: n.rule, prefix: n.value.slice(0, 6) });
    for (const [rule, re] of patterns) {
      const m = re.exec(line);
      if (m) hits.push({ file: name, line: i + 1, rule, prefix: m[0].slice(0, 6) });
    }
    if (isJson) {
      const l = line.replace(/\r$/, '');
      if (l.includes('\r')) nonJson.push({ file: name, line: i + 1, why: 'bare CR inside a line' });
      else {
        try {
          const v = JSON.parse(l);
          if (typeof v !== 'object' || v === null) nonJson.push({ file: name, line: i + 1, why: 'not an object' });
        } catch { nonJson.push({ file: name, line: i + 1, why: 'not JSON', start: l.slice(0, 40) }); }
      }
    }
  });
}

const result = {
  scannedAt: new Date().toISOString(),
  dirs: dirs.map((d) => d.replace(/\\/g, '/').replace(/^.*\/(\.run\/.*)$/, '$1')),
  files: files.map((f) => basename(f)),
  lines,
  needles: needles.map((n) => n.rule),
  patterns: patterns.map(([r]) => r),
  hits,
  nonJsonLines: nonJson,
  result: hits.length === 0 && nonJson.length === 0 ? 'PASS' : 'FAIL',
};
if (out) writeFileSync(out, JSON.stringify(result, null, 2));
console.log(`log scan: ${files.length} files, ${lines} lines, ${hits.length} secret/marker hits, ${nonJson.length} non-JSON lines in JSON logs -> ${result.result}`);
for (const h of hits.slice(0, 20)) console.log(`  HIT ${h.file}:${h.line} ${h.rule} (${h.prefix}...)`);
for (const h of nonJson.slice(0, 10)) console.log(`  NON-JSON ${h.file}:${h.line} ${h.why}`);
process.exit(result.result === 'PASS' ? 0 : 1);
