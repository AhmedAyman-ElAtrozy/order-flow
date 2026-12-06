import type { LoggerService } from '@nestjs/common';
import pino from 'pino';
import { currentContext } from './request-context';

// Paths that may hold a secret. Code never logs them on purpose; redaction is
// the second line of defence if an object is logged whole by mistake.
const REDACT = [
  'password',
  '*.password',
  'passwordHash',
  '*.passwordHash',
  'accessToken',
  '*.accessToken',
  'token',
  '*.token',
  'authorization',
  '*.authorization',
  'headers.authorization',
  '*.headers.authorization',
  'headers.cookie',
  '*.headers.cookie',
];

// One JSON logger for the process. Writes to process.stdout (a plain stream,
// so tests can capture it). The mixin adds correlationId and orderId from the
// request context to every line written inside a request.
export const logger = pino(
  {
    level: process.env.LOG_LEVEL ?? 'info',
    base: { service: 'api-identity' },
    // Field names shared by all four services (Task 27): timestamp, level, service, message.
    messageKey: 'message',
    timestamp: () => `,"timestamp":"${new Date().toISOString()}"`,
    formatters: { level: (label) => ({ level: label }) },
    redact: { paths: REDACT, censor: '[REDACTED]' },
    mixin() {
      const ctx = currentContext();
      if (!ctx) return {};
      return ctx.orderId
        ? { correlationId: ctx.correlationId, orderId: ctx.orderId }
        : { correlationId: ctx.correlationId };
    },
  },
  process.stdout,
);

// NestLogger routes Nest's own messages (startup, route mapping) through pino.
export class NestLogger implements LoggerService {
  log(message: unknown, ...rest: unknown[]): void {
    logger.info(ctx(rest), text(message));
  }
  error(message: unknown, ...rest: unknown[]): void {
    logger.error(ctx(rest), text(message));
  }
  warn(message: unknown, ...rest: unknown[]): void {
    logger.warn(ctx(rest), text(message));
  }
  debug(message: unknown, ...rest: unknown[]): void {
    logger.debug(ctx(rest), text(message));
  }
  verbose(message: unknown, ...rest: unknown[]): void {
    logger.trace(ctx(rest), text(message));
  }
}

function text(message: unknown): string {
  return typeof message === 'string' ? message : JSON.stringify(message);
}

// Nest passes the context name as the last parameter.
function ctx(rest: unknown[]): { context?: string } {
  const last = rest[rest.length - 1];
  return typeof last === 'string' ? { context: last } : {};
}
