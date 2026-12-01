import { ArgumentsHost, Catch, ExceptionFilter, HttpException } from '@nestjs/common';
import type { Response } from 'express';
import { ApiError, Errors } from './api-error';
import { logger } from './logger';
import { correlationIdOf } from '../middleware/correlation-id.middleware';
import { UpstreamUnavailableError } from '../clients/order-service/order-service.client';

// ErrorBody is the ONLY shape a non-2xx public response ever has.
export interface ErrorBody {
  error: string;
  message: string;
  correlationId: string;
}

// AllExceptionsFilter turns anything thrown into the contract error body.
// ApiError keeps its status/code/message. Nest's own HttpExceptions (unknown
// route, etc.) are mapped to a public code. Everything else is a bug: 500
// with the fixed message "internal error"; the real error goes to the log
// only, never to the client (no stack traces, no upstream text).
@Catch()
export class AllExceptionsFilter implements ExceptionFilter {
  catch(exception: unknown, host: ArgumentsHost): void {
    const res = host.switchToHttp().getResponse<Response>();
    const apiError = toApiError(exception);
    if (apiError.status >= 500) {
      logger.error({ err: describeError(exception), status: apiError.status }, 'request failed');
    }
    sendError(res, apiError);
  }
}

export function sendError(res: Response, err: ApiError): void {
  if (res.headersSent) return;
  for (const [k, v] of Object.entries(err.headers)) res.setHeader(k, v);
  const body: ErrorBody = { error: err.code, message: err.message, correlationId: correlationIdOf(res) };
  res.status(err.status).json(body);
}

export function toApiError(exception: unknown): ApiError {
  if (exception instanceof ApiError) return exception;
  // Timeout, refused or reset talking to the Orchestrator: "retry later".
  if (exception instanceof UpstreamUnavailableError) return Errors.upstreamUnavailable();
  if (exception instanceof HttpException) {
    const status = exception.getStatus();
    if (status === 401) return Errors.unauthenticated();
    if (status === 403) return Errors.forbidden();
    // Unknown route or wrong method: 404 (405 is not a public status).
    if (status === 404 || status === 405) return Errors.notFound();
    if (status >= 400 && status < 500) return Errors.validation('invalid request');
  }
  return Errors.internal();
}

// describeError keeps the log line useful without dumping request objects.
export function describeError(e: unknown): { type: string; message: string; stack?: string } {
  if (e instanceof Error) return { type: e.name, message: e.message, stack: e.stack };
  return { type: typeof e, message: String(e) };
}
