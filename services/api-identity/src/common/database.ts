import { Pool } from 'pg';
import type { DbConfig } from './config';

export const DB_POOL = Symbol('DB_POOL');

// createPool connects as identity_svc. Its search_path is "identity" and it
// has no USAGE on any other schema (ADR-004), so this service cannot read
// another service's tables even by mistake.
export function createPool(db: DbConfig): Pool {
  return new Pool({
    host: db.host,
    port: db.port,
    database: db.database,
    user: db.user,
    password: db.password,
    max: db.maxConns,
    connectionTimeoutMillis: 2000,
    // A stuck query must not hold a login request past the client's patience.
    statement_timeout: 3000,
    idleTimeoutMillis: 30000,
    application_name: 'api-identity',
  });
}

// isDbUnavailable: connection-level failures (refused, reset, timeout, server
// shutting down, too many connections) are "retry later" (503), not bugs (500).
export function isDbUnavailable(err: unknown): boolean {
  if (!(err instanceof Error)) return false;
  const code = (err as { code?: unknown }).code;
  if (typeof code === 'string') {
    if (['ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'ENOTFOUND', 'EHOSTUNREACH', 'EPIPE'].includes(code)) return true;
    // SQLSTATE 08xxx connection exception, 53xxx insufficient resources,
    // 57P0x admin/crash shutdown, 57014 statement timeout.
    if (/^(08|53)/.test(code) || /^57P0/.test(code) || code === '57014') return true;
  }
  return /timeout|Connection terminated/i.test(err.message);
}
