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

// withClient checks a client out of the pool and guards it: while it is checked out,
// the pool's 'error' listener does NOT cover it, so a connection the server
// terminates between two statements (Postgres restart, pg_terminate_backend) would
// emit an unhandled 'error' event and kill the process (Task 23 finding, the same
// class of bug as the Week 3 gateway crash). The listener records the error; the
// next statement on that client fails normally and the client is discarded.
async function withClient(pool, fn) {
  const client = await pool.connect();
  let lost = null;
  const onError = (err) => {
    lost = err;
    logger.warn({ event: 'db_active_client_error', err: err.message }, 'database connection lost while checked out; it will be discarded');
  };
  client.on('error', onError);
  try {
    return await fn(client, () => lost, (err) => {
      lost = lost || err;
    });
  } finally {
    client.removeListener('error', onError);
    client.release(lost || undefined);
  }
}

// inTx runs fn(client) in one transaction on one pooled, guarded connection.
async function inTx(pool, fn) {
  return withClient(pool, (client, lost, markLost) => runTx(client, fn, lost, markLost));
}

async function runTx(client, fn, lost, markLost) {
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    if (!lost()) {
      // A failing ROLLBACK means the connection itself is gone: discard it.
      await client.query('ROLLBACK').catch(markLost);
    }
    throw err;
  }
}

module.exports = { createPool, isDbUnavailable, inTx, withClient };
