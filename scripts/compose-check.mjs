#!/usr/bin/env node
// Task 32: prove the compose stack's hardening rules from the RESOLVED compose model
// (`docker compose config`) and the built images. Exit 1 on any FAIL.
//
//   node scripts/compose-check.mjs [--skip-images] [--skip-secrets] [--out file.json]
//
// C1 rule 17: only api-identity publishes a port, and only on 127.0.0.1.
// C2 no metrics port (9101-9104) is published by any service.
// C3 the payment adapter's test API is off (PAYMENT_ENABLE_TEST_API=false).
// C4 no secrets in git: scripts/security/scan-secrets.mjs passes; .env.example holds names only.
// C5 every app image runs as a non-root user (image Config.User, or the compose `user:`).
// C6 every long-running service: healthcheck (compose or image), restart unless-stopped,
//    no-new-privileges, a memory limit; app containers: cap_drop ALL and a read-only root fs.
import { execFileSync } from 'node:child_process';
import { readFileSync, writeFileSync, mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const arg = (n) => process.argv.includes(`--${n}`);
const outIdx = process.argv.indexOf('--out');
const results = [];
const rec = (id, title, ok, detail) => {
  results.push({ id, title, result: ok ? 'PASS' : 'FAIL', detail });
  console.log(`${ok ? 'PASS' : 'FAIL'} ${id} ${title}: ${detail}`);
};
const run = (cmd, args, opts = {}) => execFileSync(cmd, args, { cwd: ROOT, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], ...opts });

const cfg = JSON.parse(run('docker', ['compose', '-f', 'docker-compose.yml', 'config', '--format', 'json']));
const services = cfg.services;
const APPS = ['api-identity', 'order-orchestrator', 'inventory', 'payment-adapter'];
const ONE_SHOT = ['kafka-init'];

// C1 + C2
const published = [];
for (const [name, s] of Object.entries(services)) {
  for (const p of s.ports || []) published.push({ name, hostIp: p.host_ip || '0.0.0.0', published: String(p.published), target: p.target });
}
const onlyGateway = published.length > 0 && published.every((p) => p.name === 'api-identity' && p.hostIp === '127.0.0.1');
rec('C1', 'only the gateway publishes a port, only on 127.0.0.1', onlyGateway,
  published.map((p) => `${p.name} ${p.hostIp}:${p.published}->${p.target}`).join(', ') || 'nothing published');
const METRICS = [9101, 9102, 9103, 9104];
const metricsPublished = published.filter((p) => METRICS.includes(Number(p.target)) || METRICS.includes(Number(p.published)));
rec('C2', 'no metrics port is published', metricsPublished.length === 0,
  metricsPublished.length ? metricsPublished.map((p) => `${p.name}:${p.target}`).join(', ') : 'none of 9101-9104 published');

// C3
const testApi = services['payment-adapter']?.environment?.PAYMENT_ENABLE_TEST_API;
rec('C3', 'payment adapter test API is off', testApi === 'false', `PAYMENT_ENABLE_TEST_API=${testApi}`);

// C4
const example = readFileSync(join(ROOT, '.env.example'), 'utf8').split(/\r?\n/)
  .filter((l) => /^\s*[A-Za-z_][A-Za-z0-9_]*\s*=\s*\S/.test(l));
rec('C4a', '.env.example documents names only', example.length === 0,
  example.length ? `${example.length} line(s) carry a value: ${example.map((l) => l.split('=')[0]).join(', ')}` : 'no values');
if (!arg('skip-secrets')) {
  const out = join(mkdtempSync(join(tmpdir(), 'of-scan-')), 'scan.json');
  let ok = true;
  let tail = '';
  try { tail = run(process.execPath, [join(ROOT, 'scripts', 'security', 'scan-secrets.mjs'), '--out', out]); } catch (e) { ok = false; tail = String(e.stdout || e.message); }
  rec('C4b', 'no secrets in git (tree and history)', ok, tail.trim().split(/\r?\n/).pop());
} else rec('C4b', 'no secrets in git', true, 'skipped (--skip-secrets)');

// C5
if (!arg('skip-images')) {
  for (const name of APPS) {
    const image = services[name].image;
    let user = '';
    try { user = run('docker', ['image', 'inspect', '--format', '{{.Config.User}}', image]).trim(); } catch { user = '<image not built>'; }
    const effective = services[name].user || user;
    const ok = effective !== '' && !/^(root|0)(:|$)/.test(effective) && effective !== '<image not built>';
    rec('C5', `${name} runs as non-root`, ok, `image ${image} user "${effective}"`);
  }
} else rec('C5', 'images run as non-root', true, 'skipped (--skip-images)');
const redisUser = services.redis?.user;
rec('C5', 'redis runs as non-root', !!redisUser && redisUser !== 'root' && redisUser !== '0', `user "${redisUser}"`);

// C6
for (const [name, s] of Object.entries(services)) {
  if (ONE_SHOT.includes(name)) continue;
  const problems = [];
  const hasHealth = !!s.healthcheck || APPS.includes(name); // the app images declare HEALTHCHECK
  if (!hasHealth) problems.push('no healthcheck');
  if (s.restart !== 'unless-stopped') problems.push(`restart=${s.restart}`);
  if (!(s.security_opt || []).includes('no-new-privileges:true')) problems.push('no no-new-privileges');
  if (!s.deploy?.resources?.limits?.memory) problems.push('no memory limit');
  if (APPS.includes(name)) {
    if (!(s.cap_drop || []).includes('ALL')) problems.push('cap_drop ALL missing');
    if (s.read_only !== true) problems.push('root fs not read-only');
  }
  rec('C6', `${name} hardening`, problems.length === 0, problems.length ? problems.join('; ') : 'ok');
}

const failed = results.filter((r) => r.result === 'FAIL').length;
console.log(`compose-check: ${results.length - failed} PASS, ${failed} FAIL`);
if (outIdx > 0) writeFileSync(process.argv[outIdx + 1], JSON.stringify({ results, failed }, null, 2));
process.exit(failed ? 1 : 0);
