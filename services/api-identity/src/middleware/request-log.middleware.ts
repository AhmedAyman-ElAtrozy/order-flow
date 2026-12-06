import type { NextFunction, Request, Response } from 'express';
import { logger } from '../common/logger';
import { httpDuration, httpRequests, methodLabel, statusClass } from '../common/metrics';
import { currentContext } from '../common/request-context';
import { correlationIdOf } from './correlation-id.middleware';

// logRequests writes one line per request when the response is finished:
// method, path (no query string), status, duration, correlationId and the
// orderId once a handler has set it. Headers and bodies are never logged,
// so a token or password cannot leak through this line.
export function logRequests(req: Request, res: Response, next: NextFunction): void {
  const start = process.hrtime.bigint();
  // The 'finish' listener runs outside the request's async context, so read
  // the context object now; handlers mutate it (orderId) before 'finish'.
  const ctx = currentContext();
  res.on('finish', () => {
    const durationMs = Number(process.hrtime.bigint() - start) / 1e6;
    const line: Record<string, unknown> = {
      correlationId: ctx?.correlationId ?? correlationIdOf(res),
      method: req.method,
      path: req.path,
      status: res.statusCode,
      durationMs: Math.round(durationMs * 10) / 10,
    };
    if (ctx?.orderId) line.orderId = ctx.orderId;
    logger.info(line, 'request');
    const labels = { route: routeTemplate(req), method: methodLabel(req.method), status_class: statusClass(res.statusCode) };
    httpRequests.inc(labels);
    httpDuration.observe(labels, durationMs / 1000);
  });
  next();
}

// routeTemplate is the matched Express route ("/orders/:id"), never the concrete path, so
// an order id can never become a metric label. Unmatched requests share one value.
function routeTemplate(req: Request): string {
  const route: unknown = (req as { route?: unknown }).route;
  const path: unknown = route && typeof route === 'object' ? (route as { path?: unknown }).path : undefined;
  if (typeof path === 'string') return `${req.baseUrl}${path}`;
  return 'unmatched';
}
