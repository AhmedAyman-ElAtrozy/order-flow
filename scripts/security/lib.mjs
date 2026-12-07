// Shared helpers for the Task 25 security tests (dev/test tooling only).
//
// - readDevEnv(): .env.example overlaid by .env (the same rule as scripts/lib/services.ps1).
//   Secret VALUES are used to sign test tokens and callbacks and to search logs for leaks;
//   they are never printed or written to a results file.
// - sql(): admin SQL through the postgres container (a test tool reads both schemas,
//   services never do; ADR-035).
// - http(): fetch wrapper that keeps every non-2xx response for the leakage checks (F).
// - raw(): a hand-written HTTP/1.1 request over a socket, for headers fetch refuses to send
//   (CR/LF inside a value).

import { execFileSync } from 'node:child_process';
import { createHmac, createPrivateKey, createPublicKey, sign as rsaSign } from 'node:crypto';
import { readFileSync, existsSync } from 'node:fs';
import { connect } from 'node:net';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

export const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..');

function parseDotEnv(path) {
  const out = {};
  if (!existsSync(path)) return out;
  for (const line of readFileSync(path, 'utf8').split(/\r?\n/)) {
    const m = /^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$/.exec(line);
    if (m) out[m[1]] = m[2].trim();
  }
  return out;
}

export function readDevEnv() {
  return { ...parseDotEnv(join(ROOT, '.env.example')), ...parseDotEnv(join(ROOT, '.env')) };
}

export const USERS = {
  alice: '3f1c9e2a-6b7d-4e58-a1c3-9d2e4f6b8a01',
  bob: '8b2d4f6a-0c1e-4a3b-9d5f-7e9a1b3c5d02',
  sam: '5c7e9a1b-3d5f-4b7a-8c9e-0f2a4b6c8d03',
  olga: '9d1f3a5c-7e9b-4d1a-8b3c-5e7f9a1b3c04',
};

export function sql(env, query) {
  const out = execFileSync(
    'docker',
    ['compose', '-f', 'docker-compose.yml', '-f', 'docker-compose.dev.yml', 'exec', '-T',
      '-e', `PGPASSWORD=${env.POSTGRES_ADMIN_PASSWORD}`, 'postgres',
      'psql', '-h', '127.0.0.1', '-U', env.POSTGRES_ADMIN_USER, '-d', 'orderflow',
      '-At', '-F', '|', '-v', 'ON_ERROR_STOP=1', '-c', query],
    { cwd: ROOT, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] },
  );
  return out.split(/\r?\n/).filter((l) => l !== '').map((l) => l.split('|'));
}

export function sql1(env, query) {
  const rows = sql(env, query);
  return rows.length ? rows[0][0] : null;
}

// Every response with status >= 400 seen by http(), for the leakage checks.
export const errorResponses = [];

// Connection errors that mean "the pooled socket was already closed", counted when retried.
const STALE_SOCKET = new Set(['ECONNRESET', 'UND_ERR_SOCKET', 'EPIPE']);
export const transportRetries = { count: 0, last: '' };

export async function http(method, url, { token, headers = {}, body, rawBody, tag } = {}) {
  const h = { ...headers };
  if (token) h.authorization = `Bearer ${token}`;
  let b;
  if (rawBody !== undefined) b = rawBody;
  else if (body !== undefined) b = JSON.stringify(body);
  if (b !== undefined && !Object.keys(h).some((k) => k.toLowerCase() === 'content-type')) h['content-type'] = 'application/json';
  let res;
  for (let attempt = 1; ; attempt++) {
    try {
      res = await fetch(url, { method, headers: h, body: b, redirect: 'manual', signal: AbortSignal.timeout(15000) });
      break;
    } catch (err) {
      const code = String(err?.cause?.code ?? err?.code ?? '');
      // Task 31: a reused keep-alive socket that the server closed at its idle timeout fails
      // BEFORE any response byte (the server never sees the request). Retry that once; a
      // refused connection (a real outage) or a timeout is never retried.
      if (attempt === 1 && STALE_SOCKET.has(code)) {
        transportRetries.count++;
        transportRetries.last = `${method} ${url}: ${code}`;
        continue;
      }
      return { status: 0, text: `${code || ''} ${err?.cause?.message ?? err?.message ?? err}`.trim(), json: null, headers: new Headers() };
    }
  }
  const text = await res.text();
  let json = null;
  try { json = JSON.parse(text); } catch { /* not JSON */ }
  const out = { status: res.status, text, json, headers: res.headers };
  if (res.status >= 400) {
    errorResponses.push({
      tag: tag ?? `${method} ${new URL(url).port}${new URL(url).pathname.replace(/[0-9a-f-]{36}/gi, '{id}')}`,
      status: res.status,
      text,
      poweredBy: res.headers.get('x-powered-by'),
      server: res.headers.get('server'),
    });
  }
  return out;
}

// raw sends `head` (request line + headers, CRLF separated, no final blank line) and an
// optional body, and returns the status line's code and the whole response text.
export function raw(port, head, body = '') {
  return new Promise((resolveP) => {
    const sock = connect({ host: '127.0.0.1', port });
    let data = '';
    const done = () => {
      const m = /^HTTP\/1\.[01] (\d{3})/.exec(data);
      resolveP({ status: m ? Number(m[1]) : 0, text: data });
    };
    sock.setTimeout(10000, () => sock.destroy());
    sock.on('data', (d) => { data += d.toString('latin1'); });
    sock.on('close', done);
    sock.on('error', () => { /* close follows */ });
    sock.on('connect', () => {
      const len = Buffer.byteLength(body);
      sock.write(`${head}\r\nContent-Length: ${len}\r\nConnection: close\r\n\r\n${body}`, 'latin1');
    });
  });
}

// ---- JWT helpers (test tokens) -------------------------------------------------------------
const b64 = (o) => Buffer.from(typeof o === 'string' ? o : JSON.stringify(o)).toString('base64url');

export function rs256(header, claims, keyObject) {
  const input = `${b64(header)}.${b64(claims)}`;
  return `${input}.${rsaSign('sha256', Buffer.from(input), keyObject).toString('base64url')}`;
}

export function hs256(header, claims, secret) {
  const input = `${b64(header)}.${b64(claims)}`;
  return `${input}.${createHmac('sha256', secret).update(input).digest('base64url')}`;
}

export function unsigned(header, claims) {
  return `${b64(header)}.${b64(claims)}.`;
}

export function devKeys() {
  const pem = readFileSync(join(ROOT, 'keys', 'private.pem'), 'utf8');
  const priv = createPrivateKey(pem);
  const pubPem = readFileSync(join(ROOT, 'keys', 'public.pem'), 'utf8');
  return { priv, pub: createPublicKey(priv), pubPem };
}

// Callback signing exactly as the adapter does (contracts/http.md): hex HMAC-SHA256 over
// timestamp + "." + rawBody.
export function signCallback(secret, ts, rawBody) {
  return createHmac('sha256', secret).update(`${ts}.${rawBody}`).digest('hex');
}

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export async function waitFor(seconds, fn) {
  const end = Date.now() + seconds * 1000;
  while (Date.now() < end) {
    if (await fn()) return true;
    await sleep(300);
  }
  return false;
}
