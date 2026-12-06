import { CanActivate, ExecutionContext, Inject, Injectable } from '@nestjs/common';
import { Reflector } from '@nestjs/core';
import type { Request } from 'express';
import { ApiError } from '../common/api-error';
import { AppConfig, BucketConfig, CONFIG, RateLimitConfig } from '../common/config';
import { logger } from '../common/logger';
import { rateLimitFailOpen, rateLimitRejections } from '../common/metrics';
import { REDIS, type RateLimitRedis } from '../common/redis';
import { principalOf } from './principal';
import { IS_PUBLIC } from './public.decorator';

// RateLimitGuard runs after JwtAuthGuard. One token bucket per user id for
// authenticated routes, and one per client IP for the public login route
// (there is no user yet, and it is the endpoint worth brute-forcing).
//
// Fail OPEN (rule 15): if Redis is down or slow, the request is allowed and
// a warning is logged. Losing rate limiting for a while is better than
// losing the whole API because an optional cache is down.
@Injectable()
export class RateLimitGuard implements CanActivate {
  private readonly cfg: RateLimitConfig;
  private lastWarn = 0;
  private suppressed = 0;

  constructor(
    private readonly reflector: Reflector,
    @Inject(CONFIG) config: AppConfig,
    @Inject(REDIS) private readonly redis: RateLimitRedis,
  ) {
    this.cfg = config.rateLimit;
  }

  async canActivate(context: ExecutionContext): Promise<boolean> {
    if (!this.cfg.enabled) return true;
    const req = context.switchToHttp().getRequest<Request>();
    const principal = principalOf(req);
    let key: string;
    let bucket: BucketConfig;
    if (principal) {
      key = `${this.cfg.keyPrefix}:user:${principal.userId}`;
      bucket = this.cfg.user;
    } else if (this.reflector.getAllAndOverride<boolean>(IS_PUBLIC, [context.getHandler(), context.getClass()])) {
      key = `${this.cfg.keyPrefix}:login:${clientIp(req)}`;
      bucket = this.cfg.login;
    } else {
      return true; // unreachable: JwtAuthGuard already rejected it
    }

    let allowed: number;
    let retryAfterMs: number;
    try {
      [allowed, retryAfterMs] = await this.redis.takeToken(key, bucket.capacity, bucket.refillPerSec / 1000, 1);
    } catch (err) {
      rateLimitFailOpen.inc();
      this.warnFailOpen(err);
      return true;
    }
    if (allowed === 1) return true;
    const retryAfter = Math.max(1, Math.ceil(retryAfterMs / 1000));
    logger.info({ event: 'rate_limited', bucket: principal ? 'user' : 'login', retryAfter }, 'rate limited');
    rateLimitRejections.inc({ bucket: principal ? 'user' : 'login' });
    throw new ApiError(429, 'RATE_LIMITED', 'too many requests, retry later', { 'Retry-After': String(retryAfter) });
  }

  // At most one warning per 10 s, with the count of the ones suppressed.
  private warnFailOpen(err: unknown): void {
    const now = Date.now();
    if (now - this.lastWarn < 10000) {
      this.suppressed++;
      return;
    }
    logger.warn(
      { event: 'rate_limit_fail_open', err: err instanceof Error ? err.message : String(err), suppressed: this.suppressed },
      'rate limiter unavailable, request allowed (fail open)',
    );
    this.lastWarn = now;
    this.suppressed = 0;
  }
}

// The gateway is the edge (rule 17: the only published port), so the socket
// address is the client. X-Forwarded-For is NOT trusted: a client could set
// it to get a fresh bucket on every request.
function clientIp(req: Request): string {
  return req.socket.remoteAddress ?? 'unknown';
}
