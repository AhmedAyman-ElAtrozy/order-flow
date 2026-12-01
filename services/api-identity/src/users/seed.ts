import type { Pool } from 'pg';
import type { Role } from './users.repository';
import { hashPassword, verifyPassword } from './password';

// Synthetic dev users. The ids match scripts/dev-token.mjs, so tokens and
// orders made before the gateway existed still belong to the same people.
// Passwords are NOT here: each comes from an env var (.env, with dev
// defaults in .env.example).
export interface SeedUser {
  id: string;
  username: string;
  role: Role;
  passwordEnv: string;
}

export const SEED_USERS: readonly SeedUser[] = [
  { id: '3f1c9e2a-6b7d-4e58-a1c3-9d2e4f6b8a01', username: 'alice', role: 'customer', passwordEnv: 'IDENTITY_SEED_PASSWORD_ALICE' },
  { id: '8b2d4f6a-0c1e-4a3b-9d5f-7e9a1b3c5d02', username: 'bob', role: 'customer', passwordEnv: 'IDENTITY_SEED_PASSWORD_BOB' },
  { id: '5c7e9a1b-3d5f-4b7a-8c9e-0f2a4b6c8d03', username: 'sam', role: 'support', passwordEnv: 'IDENTITY_SEED_PASSWORD_SAM' },
  { id: '9d1f3a5c-7e9b-4d1a-8b3c-5e7f9a1b3c04', username: 'olga', role: 'ops_admin', passwordEnv: 'IDENTITY_SEED_PASSWORD_OLGA' },
];

export const MIN_SEED_PASSWORD_LENGTH = 12;

export function seedPasswords(env: Record<string, string | undefined>): Map<string, string> {
  const missing: string[] = [];
  const out = new Map<string, string>();
  for (const u of SEED_USERS) {
    const pw = env[u.passwordEnv];
    if (!pw || pw.length < MIN_SEED_PASSWORD_LENGTH) missing.push(u.passwordEnv);
    else out.set(u.username, pw);
  }
  if (missing.length > 0) {
    throw new Error(`seed passwords missing or shorter than ${MIN_SEED_PASSWORD_LENGTH} chars: ${missing.join(', ')}`);
  }
  return out;
}

// seedUsers is idempotent. A user whose stored hash already matches its env
// password is left alone; otherwise the row is inserted or its hash and role
// are updated (so changing a dev password in .env takes effect on the next
// seed). Returns the usernames written.
export async function seedUsers(pool: Pool, passwords: Map<string, string>): Promise<string[]> {
  const written: string[] = [];
  for (const u of SEED_USERS) {
    const password = passwords.get(u.username);
    if (password === undefined) throw new Error(`no password for ${u.username}`);
    const { rows } = await pool.query<{ password_hash: string; role: string }>(
      'SELECT password_hash, role FROM identity.users WHERE username = $1',
      [u.username],
    );
    const current = rows[0];
    if (current && current.role === u.role && (await verifyPassword(current.password_hash, password))) continue;
    const hash = await hashPassword(password);
    await pool.query(
      `INSERT INTO identity.users (id, username, password_hash, role)
       VALUES ($1, $2, $3, $4)
       ON CONFLICT (username) DO UPDATE SET password_hash = EXCLUDED.password_hash, role = EXCLUDED.role`,
      [u.id, u.username, hash, u.role],
    );
    written.push(u.username);
  }
  return written;
}
