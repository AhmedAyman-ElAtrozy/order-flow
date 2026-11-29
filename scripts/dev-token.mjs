#!/usr/bin/env node
// DEV ONLY: sign an RS256 JWT with keys/private.pem for manual testing of the
// Order Orchestrator before the gateway (Task 07) exists. Node crypto only.
//
//   node scripts/dev-token.mjs                          # alice, customer, 15 min
//   node scripts/dev-token.mjs --user bob
//   node scripts/dev-token.mjs --role support --sub 0b6f3c1e-2a4d-4c8e-9f10-1a2b3c4d5e01
//   node scripts/dev-token.mjs --ttl 60
//
// Prints only the token, so it can be captured: $t = node scripts/dev-token.mjs
// iss/aud default to the Orchestrator's defaults (JWT_ISSUER, JWT_AUDIENCE
// env vars override both sides). The users are synthetic.

import { readFileSync } from 'node:fs';
import { sign } from 'node:crypto';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const USERS = {
  alice: '3f1c9e2a-6b7d-4e58-a1c3-9d2e4f6b8a01',
  bob: '8b2d4f6a-0c1e-4a3b-9d5f-7e9a1b3c5d02',
  sam: '5c7e9a1b-3d5f-4b7a-8c9e-0f2a4b6c8d03', // support
  olga: '9d1f3a5c-7e9b-4d1a-8b3c-5e7f9a1b3c04', // ops_admin
};
const ROLES = ['customer', 'support', 'ops_admin'];

function arg(name, def) {
  const i = process.argv.indexOf(`--${name}`);
  return i > 0 && process.argv[i + 1] ? process.argv[i + 1] : def;
}

const user = arg('user', 'alice');
const sub = arg('sub', USERS[user]);
const role = arg('role', { sam: 'support', olga: 'ops_admin' }[user] ?? 'customer');
const ttl = Number(arg('ttl', '900'));

if (!sub) fail(`unknown --user ${user}; known: ${Object.keys(USERS).join(', ')}, or pass --sub <uuid>`);
if (!ROLES.includes(role)) fail(`--role must be one of ${ROLES.join(', ')}`);
if (!Number.isInteger(ttl) || ttl < 1 || ttl > 86400) fail('--ttl must be 1..86400 seconds');

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
let privateKey;
try {
  privateKey = readFileSync(join(root, 'keys', 'private.pem'), 'utf8');
} catch {
  fail('keys/private.pem not found: run node scripts/gen-keys.mjs (or .\\scripts\\dev.ps1 up)');
}

const now = Math.floor(Date.now() / 1000);
const b64url = (obj) => Buffer.from(JSON.stringify(obj)).toString('base64url');
const header = b64url({ alg: 'RS256', typ: 'JWT' });
const payload = b64url({
  sub,
  role,
  iss: process.env.JWT_ISSUER || 'orderflow-api-identity',
  aud: process.env.JWT_AUDIENCE || 'orderflow',
  iat: now,
  exp: now + ttl,
});
// For an RSA key, crypto.sign('sha256', ...) is RSASSA-PKCS1-v1_5 + SHA-256 = RS256.
const signature = sign('sha256', Buffer.from(`${header}.${payload}`), privateKey).toString('base64url');
process.stdout.write(`${header}.${payload}.${signature}\n`);

function fail(msg) {
  process.stderr.write(`dev-token: ${msg}\n`);
  process.exit(1);
}
