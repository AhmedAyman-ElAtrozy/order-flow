import { Inject, Injectable } from '@nestjs/common';
import type { Pool } from 'pg';
import { Errors } from '../common/api-error';
import { DB_POOL, isDbUnavailable } from '../common/database';

export type Role = 'customer' | 'support' | 'ops_admin';
export const ROLES: readonly Role[] = ['customer', 'support', 'ops_admin'];

export interface User {
  id: string;
  username: string;
  passwordHash: string;
  role: Role;
}

interface UserRow {
  id: string;
  username: string;
  password_hash: string;
  role: Role;
}

@Injectable()
export class UsersRepository {
  constructor(@Inject(DB_POOL) private readonly pool: Pool) {}

  async findByUsername(username: string): Promise<User | null> {
    try {
      const { rows } = await this.pool.query<UserRow>(
        'SELECT id, username, password_hash, role FROM identity.users WHERE username = $1',
        [username],
      );
      const row = rows[0];
      return row ? { id: row.id, username: row.username, passwordHash: row.password_hash, role: row.role } : null;
    } catch (err) {
      if (isDbUnavailable(err)) throw Errors.upstreamUnavailable();
      throw err;
    }
  }
}
