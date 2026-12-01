import { CanActivate, ExecutionContext, Injectable } from '@nestjs/common';
import { Reflector } from '@nestjs/core';
import { Errors } from '../common/api-error';
import { logger } from '../common/logger';
import type { Role } from '../users/users.repository';
import { principalOf } from './principal';
import { IS_PUBLIC } from './public.decorator';
import { ROLES_KEY } from './roles.decorator';

// RolesGuard runs after JwtAuthGuard: a valid token whose role is not listed
// in @Roles gets 403 FORBIDDEN.
@Injectable()
export class RolesGuard implements CanActivate {
  constructor(private readonly reflector: Reflector) {}

  canActivate(context: ExecutionContext): boolean {
    const targets = [context.getHandler(), context.getClass()];
    if (this.reflector.getAllAndOverride<boolean>(IS_PUBLIC, targets)) return true;
    const allowed = this.reflector.getAllAndOverride<Role[] | undefined>(ROLES_KEY, targets) ?? [];
    const principal = principalOf(context.switchToHttp().getRequest());
    if (!principal) throw Errors.unauthenticated();
    if (!allowed.includes(principal.role)) {
      logger.info({ event: 'forbidden', userId: principal.userId, role: principal.role }, 'forbidden');
      throw Errors.forbidden();
    }
    return true;
  }
}
