'use strict';

// Regression test (Task 23 finding): a pooled client that is CHECKED OUT (inside a
// transaction) when Postgres terminates its connection must not crash the process.
// The pool's own 'error' listener covers only idle clients; without the guard in
// db.withClient, pg emits an unhandled 'error' event on the checked-out client and
// Node exits ("Connection terminated unexpectedly"). Real Postgres, deterministic:
// the backend is terminated while the transaction holds the client between two
// statements, and the test waits for the 'error' event before going on.

const { it, after } = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { createPool, inTx } = require('../src/db');
const { newPool, sleep } = require('./helpers');

const killer = newPool();
after(async () => {
  await killer.end();
});

function adapterPool(appName) {
  return createPool({
    host: process.env.PAYMENTS_DB_HOST || '127.0.0.1',
    port: Number(process.env.PAYMENTS_DB_PORT || 5433),
    database: 'orderflow',
    user: 'payments_svc',
    password: process.env.PAYMENTS_DB_PASSWORD,
    maxConns: 2,
    applicationName: appName,
  });
}

it('a connection terminated while checked out in a transaction fails the transaction, not the process', async () => {
  const appName = `pa-db-test-${randomUUID().slice(0, 8)}`;
  const pool = adapterPool(appName);
  const uncaught = [];
  const onUncaught = (err) => uncaught.push(err);
  process.on('uncaughtException', onUncaught);
  try {
    const failed = await inTx(pool, async (client) => {
      const { rows } = await client.query('SELECT pg_backend_pid() AS pid');
      // The client is checked out and idle between two statements: kill its backend.
      // (No listener is added here: a test listener would itself absorb the error.)
      await killer.query('SELECT pg_terminate_backend($1)', [rows[0].pid]);
      for (let i = 0; i < 50; i++) {
        const alive = await killer.query('SELECT 1 FROM pg_stat_activity WHERE pid = $1', [rows[0].pid]);
        if (alive.rowCount === 0) break;
        await sleep(50);
      }
      await sleep(500); // the socket close reaches the client: its 'error' event fires now
      await client.query('SELECT 1'); // must reject, not crash
      return 'no error';
    }).then(
      () => null,
      (err) => err,
    );
    assert.ok(failed instanceof Error, 'the transaction must fail');
    assert.deepEqual(uncaught, [], 'no uncaught error');
    // The dead client was discarded: the pool still works.
    const r = await pool.query('SELECT 1 AS ok');
    assert.equal(r.rows[0].ok, 1);
  } finally {
    process.removeListener('uncaughtException', onUncaught);
    await pool.end();
  }
});
