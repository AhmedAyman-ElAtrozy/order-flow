'use strict';

const { Pool } = require('pg');
const { logger } = require('./logger');

// createPool connects as payments_svc. Its search_path is "payments" and it has no
// USAGE on any other schema (ADR-004), so this service cannot read another
// service's tables even by mistake.
function createPool(db) {
  const pool = new Pool({
    host: db.host,
    port: db.port,
    database: db.database,
    user: db.user,
    password: db.password,
    max: db.maxConns,
    connectionTimeoutMillis: 2000,
    statement_timeout: 5000,
    idleTimeoutMillis: 30000,
    application_name: db.applicationName || 'payment-adapter',
  });
  // Week 3 carry-over (Gate #2, S8): an IDLE pooled connection closed by the server
  // (Postgres restart, pg_terminate_backend, network drop) is reported as an
  // 'error' event on the pool. Without this listener Node treats it as an unhandled
  // 'error' and the whole process exits. The pool has already discarded that
  // client; the next query opens a fresh connection.
  pool.on('error', (err) => {
    logger.warn({ event: 'db_idle_client_error', err: err.message }, 'idle database connection lost; it will be replaced');
  });
  return pool;
}

// isDbUnavailable: connection-level failures are "retry later" (503), not bugs (500).
function isDbUnavailable(err) {
  if (!(err instanceof Error)) return false;
  const code = err.code;
  if (typeof code === 'string') {
    if (['ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'ENOTFOUND', 'EHOSTUNREACH', 'EPIPE'].includes(code)) return true;
    if (/^(08|53)/.test(code) || /^57P0/.test(code) || code === '57014') return true;
  }
  return /timeout|Connection terminated/i.test(err.message);
}

// inTx runs fn(client) in one transaction on one pooled connection.
async function inTx(pool, fn) {
  const client = await pool.connect();
  let broken = null;
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch (rollbackErr) {
      broken = rollbackErr; // the connection itself is gone: do not return it to the pool
    }
    throw err;
  } finally {
    client.release(broken || undefined);
  }
}

module.exports = { createPool, isDbUnavailable, inTx };
