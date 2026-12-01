import { randomUUID } from 'node:crypto';
import type { NextFunction, Request, Response } from 'express';
import { requestContext } from '../common/request-context';

export const CORRELATION_HEADER = 'X-Correlation-Id';

// assignCorrelationId runs FIRST on every request. The gateway always
// generates a new UUID and ignores any value the client sent
// (contracts/http.md): a client must not be able to choose, or collide with,
// another flow's id. The id goes into the response header now, so even a
// request rejected later (bad JSON, 401, 429) returns it.
export function assignCorrelationId(_req: Request, res: Response, next: NextFunction): void {
  const correlationId = randomUUID();
  res.locals.correlationId = correlationId;
  res.setHeader(CORRELATION_HEADER, correlationId);
  next();
}

// bindRequestContext runs AFTER body parsing. Body parsing resumes on socket
// events, which lose AsyncLocalStorage context, so the context is entered
// only once the body is read. From here on every log line carries the id.
export function bindRequestContext(_req: Request, res: Response, next: NextFunction): void {
  requestContext.run({ correlationId: correlationIdOf(res) }, next);
}

export function correlationIdOf(res: Response): string {
  const id: unknown = res.locals.correlationId;
  return typeof id === 'string' ? id : '';
}
