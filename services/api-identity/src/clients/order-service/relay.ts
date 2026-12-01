import type { Response } from 'express';
import { ApiError, Errors, PUBLIC_STATUSES, PublicStatus } from '../../common/api-error';
import { logger } from '../../common/logger';
import { setOrderId } from '../../common/request-context';
import type { UpstreamResponse } from './order-service.client';

export interface RelayOptions {
  // TEMPORARY (ADR-019, ADR-025): the Orchestrator answers cancel with 501
  // until Task 16. Only the cancel route passes it through unchanged.
  passThrough501?: boolean;
}

const CODE_RE = /^[A-Z][A-Z_]{1,63}$/;
const MAX_MESSAGE = 500;

// relay writes an Orchestrator response to the client.
//   2xx:   status, Location and the body BYTES unchanged (an idempotent
//          replay must be byte-identical to the first response).
//   4xx:   the Orchestrator's error code and message pass through, rebuilt
//          as exactly { error, message, correlationId } with the gateway's id;
//          a status outside the public list is mapped to one inside it.
//   5xx:   never passed through. 502/503/504 -> 503 UPSTREAM_UNAVAILABLE,
//          anything else -> 500 INTERNAL "internal error".
export function relay(res: Response, up: UpstreamResponse, opts: RelayOptions = {}): void {
  if (up.status >= 200 && up.status < 300) {
    rememberOrderId(up.body);
    if (up.location) res.setHeader('Location', up.location);
    res.status(up.status).type('application/json').send(up.body);
    return;
  }
  if (up.status === 501 && opts.passThrough501) {
    res.status(501).type('application/json').send(up.body);
    return;
  }
  throw upstreamError(up);
}

export function upstreamError(up: UpstreamResponse): ApiError {
  if (up.status >= 500) {
    logger.warn({ event: 'upstream_5xx', status: up.status }, 'order service returned a server error');
    return [502, 503, 504].includes(up.status) ? Errors.upstreamUnavailable() : Errors.internal();
  }
  const status = publicStatus(up.status);
  // Pass the code and message through only when the status itself is public;
  // a remapped status (405 -> 404, 413 -> 400) gets that status's default body.
  const parsed = status === up.status ? parseError(up.body) : null;
  return parsed ? new ApiError(status, parsed.code, parsed.message) : defaultError(status);
}

function publicStatus(s: number): PublicStatus {
  if (PUBLIC_STATUSES.includes(s) && s < 500) return s as PublicStatus;
  if (s === 405) return 404;
  return 400;
}

function parseError(body: Buffer): { code: string; message: string } | null {
  try {
    const v = JSON.parse(body.toString('utf8')) as { error?: unknown; message?: unknown };
    if (typeof v.error === 'string' && CODE_RE.test(v.error) && typeof v.message === 'string') {
      return { code: v.error, message: v.message.slice(0, MAX_MESSAGE) };
    }
  } catch {
    /* not JSON: fall back to the default body */
  }
  return null;
}

function defaultError(status: PublicStatus): ApiError {
  switch (status) {
    case 401:
      return Errors.unauthenticated();
    case 403:
      return Errors.forbidden();
    case 404:
      return Errors.notFound();
    case 409:
      return new ApiError(409, 'INVALID_STATE', 'the request conflicts with the current state');
    case 429:
      return new ApiError(429, 'RATE_LIMITED', 'too many requests, retry later');
    default:
      return Errors.validation('invalid request');
  }
}

function rememberOrderId(body: Buffer): void {
  try {
    const v = JSON.parse(body.toString('utf8')) as { orderId?: unknown };
    if (typeof v.orderId === 'string') setOrderId(v.orderId);
  } catch {
    /* not an order body */
  }
}
