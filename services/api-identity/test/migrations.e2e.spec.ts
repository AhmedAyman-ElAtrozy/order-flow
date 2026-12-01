import { migrate } from '../src/users/migrations';
import { SEED_USERS } from '../src/users/seed';
import { seedAll, withPool } from './helpers';

describe('identity schema: migration and seed (real Postgres, as identity_svc)', () => {
  beforeAll(async () => {
    await seedAll();
  });

  it('connects as identity_svc with search_path identity', async () => {
    await withPool(async (pool) => {
      const { rows } = await pool.query<{ u: string; sp: string }>('SELECT current_user AS u, current_setting($1) AS sp', [
        'search_path',
      ]);
      expect(rows[0]).toEqual({ u: 'identity_svc', sp: 'identity' });
    });
  });

  it('created identity.users with the agreed columns, owned by identity_svc', async () => {
    await withPool(async (pool) => {
      const cols = await pool.query<{ column_name: string; data_type: string; is_nullable: string }>(
        `SELECT column_name, data_type, is_nullable FROM information_schema.columns
          WHERE table_schema = 'identity' AND table_name = 'users' ORDER BY ordinal_position`,
      );
      expect(cols.rows).toEqual([
        { column_name: 'id', data_type: 'uuid', is_nullable: 'NO' },
        { column_name: 'username', data_type: 'text', is_nullable: 'NO' },
        { column_name: 'password_hash', data_type: 'text', is_nullable: 'NO' },
        { column_name: 'role', data_type: 'text', is_nullable: 'NO' },
        { column_name: 'created_at', data_type: 'timestamp with time zone', is_nullable: 'NO' },
      ]);
      const owner = await pool.query<{ tableowner: string }>(
        `SELECT tableowner FROM pg_tables WHERE schemaname = 'identity' AND tablename = 'users'`,
      );
      expect(owner.rows[0]?.tableowner).toBe('identity_svc');
      const uniq = await pool.query(
        `SELECT 1 FROM pg_indexes WHERE schemaname = 'identity' AND tablename = 'users' AND indexdef LIKE '%UNIQUE%(username)%'`,
      );
      expect(uniq.rowCount).toBe(1);
      const versions = await pool.query<{ version: number }>('SELECT version FROM identity.schema_migrations ORDER BY version');
      expect(versions.rows.map((r) => r.version)).toEqual([1]);
    });
  });

  it('is idempotent: a second run applies nothing', async () => {
    await withPool(async (pool) => expect(await migrate(pool)).toEqual([]));
  });

  it('seeded 4 synthetic users (2 customers, 1 support, 1 ops_admin) with argon2id hashes', async () => {
    await withPool(async (pool) => {
      const { rows } = await pool.query<{ id: string; username: string; role: string; password_hash: string }>(
        `SELECT id, username, role, password_hash FROM identity.users WHERE username = ANY($1) ORDER BY username`,
        [SEED_USERS.map((u) => u.username)],
      );
      expect(rows.map((r) => [r.username, r.role, r.id])).toEqual(
        [...SEED_USERS].sort((a, b) => a.username.localeCompare(b.username)).map((u) => [u.username, u.role, u.id]),
      );
      for (const r of rows) expect(r.password_hash).toMatch(/^\$argon2id\$v=19\$m=19456,t=2,p=1\$/);
    });
  });

  it('enforces the role and hash CHECK constraints', async () => {
    await withPool(async (pool) => {
      await expect(
        pool.query(`INSERT INTO identity.users (username, password_hash, role) VALUES ('x-bad-role', '$argon2id$x', 'root')`),
      ).rejects.toThrow(/check constraint/);
      await expect(
        pool.query(`INSERT INTO identity.users (username, password_hash, role) VALUES ('x-plain', 'plaintext', 'customer')`),
      ).rejects.toThrow(/check constraint/);
    });
  });

  it('cannot read another service schema (ADR-004)', async () => {
    await withPool(async (pool) => {
      await expect(pool.query('SELECT 1 FROM orders.orders LIMIT 1')).rejects.toThrow(/permission denied for schema orders/);
    });
  });
});
