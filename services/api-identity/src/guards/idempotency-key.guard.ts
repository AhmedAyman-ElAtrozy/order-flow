import { CanActivate, ExecutionContext, Injectable } from '@nestjs/common';
import type { Request } from 'express';
import { ApiError } from '../common/api-error';

const IDEM_KEY_RE = /^[A-Za-z0-9_-]{1,128}$/;

// IdempotencyKeyGuard (POST /orders only). Route guards run after the global
// auth guards and BEFORE the body is validated, so a missing key is reported
// as IDEMPOTENCY_KEY_MISSING even when the body is also bad, matching the
// Orchestrator (ADR-019). The key is forwarded unchanged.
@Injectable()
export class IdempotencyKeyGuard implements CanActivate {
  canActivate(context: ExecutionContext): boolean {
    const value = context.switchToHttp().getRequest<Request>().headers['idempotency-key'];
    if (typeof value !== 'string' || !IDEM_KEY_RE.test(value)) {
      throw new ApiError(
        400,
        'IDEMPOTENCY_KEY_MISSING',
        'Idempotency-Key header is required: 1 to 128 characters, A-Z a-z 0-9 _ -',
      );
    }
    return true;
  }
}
