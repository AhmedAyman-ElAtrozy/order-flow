import type { Pool } from 'pg';

// Migrations for schema "identity", applied at startup by the gateway itself,
// connected as identity_svc (the schema owner). Plain SQL, kept in code so
// the build has no files to copy. Append only: never edit an applied entry.
export interface Migration {
  version: number;
  name: string;
  sql: string;
}

export const MIGRATIONS: readonly Migration[] = [
  {
    version: 1,
    name: 'create_users',
    sql: `
      CREATE TABLE identity.users (
        id            uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
        username      text        NOT NULL UNIQUE
                                  CHECK (username ~ '^[a-z0-9][a-z0-9_.-]{0,63}$'),
        password_hash text        NOT NULL CHECK (password_hash LIKE '$argon2id$%'),
        role          text        NOT NULL CHECK (role IN ('customer', 'support', 'ops_admin')),
        created_at    timestamptz NOT NULL DEFAULT now()
      );
    `,
  },
];

// Arbitrary constant; only this service takes it.
const MIGRATION_LOCK_KEY = 7351662140031;

// migrate applies pending migrations, each in its own transaction together
// with its schema_migrations row. A session advisory lock serialises
// instances that start at the same time, so two of them never race on DDL.
export async function migrate(pool: Pool): Promise<number[]> {
  const client = await pool.connect();
  const applied: number[] = [];
  try {
    await client.query('SELECT pg_advisory_lock($1)', [MIGRATION_LOCK_KEY]);
    try {
      await client.query(`
        CREATE TABLE IF NOT EXISTS identity.schema_migrations (
          version    integer     PRIMARY KEY,
          name       text        NOT NULL,
          applied_at timestamptz NOT NULL DEFAULT now()
        )`);
      const { rows } = await client.query<{ version: number }>('SELECT version FROM identity.schema_migrations');
      const done = new Set(rows.map((r) => r.version));
      for (const m of MIGRATIONS) {
        if (done.has(m.version)) continue;
        await client.query('BEGIN');
        try {
          await client.query(m.sql);
          await client.query('INSERT INTO identity.schema_migrations (version, name) VALUES ($1, $2)', [m.version, m.name]);
          await client.query('COMMIT');
        } catch (err) {
          await client.query('ROLLBACK');
          throw new Error(`migration ${m.version} (${m.name}) failed`, { cause: err });
        }
        applied.push(m.version);
      }
    } finally {
      await client.query('SELECT pg_advisory_unlock($1)', [MIGRATION_LOCK_KEY]);
    }
  } finally {
    client.release();
  }
  return applied;
}
