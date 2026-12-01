import { CanActivate, ExecutionContext, Injectable } from '@nestjs/common';
import { Reflector } from '@nestjs/core';
import { Errors } from '../common/api-error';
import { logger } from '../common/logger';
import { InvalidTokenError, TokenService } from '../auth/token.service';
import type { AuthedRequest } from './principal';
import { IS_PUBLIC } from './public.decorator';

const BEARER_RE = /^Bearer ([A-Za-z0-9_\-.]+)$/;

// JwtAuthGuard verifies the RS256 token on every non-public route. It does
// NOT check order ownership: the Orchestrator re-verifies the same token and
// scopes every query to its sub (rule 16). The gateway forwards the
// Authorization header unchanged.
@Injectable()
export class JwtAuthGuard implements CanActivate {
  constructor(
    private readonly reflector: Reflector,
    private readonly tokens: TokenService,
  ) {}

  canActivate(context: ExecutionContext): boolean {
    if (this.reflector.getAllAndOverride<boolean>(IS_PUBLIC, [context.getHandler(), context.getClass()])) {
      return true;
    }
    const req = context.switchToHttp().getRequest<AuthedRequest>();
    const match = BEARER_RE.exec(req.headers.authorization ?? '');
    if (!match?.[1]) {
      logger.info({ event: 'auth_rejected', reason: 'missing or malformed Authorization header' }, 'unauthenticated');
      throw Errors.unauthenticated();
    }
    try {
      req.principal = this.tokens.verify(match[1]);
      return true;
    } catch (err) {
      // The reason goes to the log only; the token itself is never logged.
      const reason = err instanceof InvalidTokenError ? err.message : 'verify failed';
      logger.info({ event: 'auth_rejected', reason }, 'unauthenticated');
      throw Errors.unauthenticated();
    }
  }
}
