import { Pool } from 'pg';
import { loadConfig } from '../src/common/config';
import { createPool } from '../src/common/database';
import { withPool } from './helpers';

// Regression (Task 18 Gate #2, scenario S8): a Postgres restart terminates the
// pool's idle connections. pg emits that as an 'error' event on the Pool; with
// no listener Node crashed the whole gateway. Real compose Postgres: we
// terminate our own idle backend the way a restart does.
describe('database pool survives a server-side connection kill (real Postgres)', () => {
  it('keeps the process alive and serves the next query on a fresh connection', async () => {
    await withPool(async (pool: Pool) => {
      expect(pool.listenerCount('error')).toBeGreaterThan(0);

      const victim = await pool.connect();
      const { rows } = await victim.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
      const pid = rows[0].pid;
      victim.release(); // now IDLE in the pool, exactly the case that crashed

      const errored = new Promise<Error>((resolve) => pool.once('error', resolve));
      const killer = createPool(loadConfig().db);
      try {
        await killer.query('SELECT pg_terminate_backend($1)', [pid]);
      } finally {
        await killer.end();
      }
      const err = await errored; // emitted, and handled: no crash
      expect(err.message).toMatch(/terminating connection/i);

      const again = await pool.query<{ pid: number }>('SELECT pg_backend_pid() AS pid');
      expect(again.rows[0].pid).not.toBe(pid);
    });
  });
});
