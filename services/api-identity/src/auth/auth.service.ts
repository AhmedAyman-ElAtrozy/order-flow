import { Injectable, OnModuleInit } from '@nestjs/common';
import { Errors } from '../common/api-error';
import { logger } from '../common/logger';
import { newDummyHash, verifyPassword } from '../users/password';
import { UsersRepository } from '../users/users.repository';
import { IssuedToken, TokenService } from './token.service';

@Injectable()
export class AuthService implements OnModuleInit {
  private dummyHash = '';

  constructor(
    private readonly users: UsersRepository,
    private readonly tokens: TokenService,
  ) {}

  async onModuleInit(): Promise<void> {
    this.dummyHash = await newDummyHash();
  }

  // login always runs exactly one argon2 verify: against the user's hash, or
  // against a dummy hash when the username is unknown. Both failures throw
  // the same ApiError, so the body and the timing are the same and a caller
  // cannot enumerate usernames.
  async login(username: string, password: string): Promise<IssuedToken> {
    const user = await this.users.findByUsername(username);
    const ok = await verifyPassword(user ? user.passwordHash : this.dummyHash, password);
    if (!user || !ok) {
      // No username, no password, no reason: nothing an attacker could use.
      logger.info({ event: 'login_failed' }, 'login failed');
      throw Errors.invalidCredentials();
    }
    logger.info({ event: 'login_succeeded', userId: user.id, role: user.role }, 'login succeeded');
    return this.tokens.issue(user.id, user.role);
  }
}
