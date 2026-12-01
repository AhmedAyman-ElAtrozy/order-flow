import type { INestApplication, Type } from '@nestjs/common';
import { NestFactory } from '@nestjs/core';
import type { NestExpressApplication } from '@nestjs/platform-express';
import express, { type NextFunction, type Request, type Response } from 'express';
import { AllExceptionsFilter, sendError } from './common/all-exceptions.filter';
import { Errors } from './common/api-error';
import { NestLogger } from './common/logger';
import { StrictValidationPipe } from './common/validation';
import { assignCorrelationId, bindRequestContext } from './middleware/correlation-id.middleware';
import { logRequests } from './middleware/request-log.middleware';

const BODY_LIMIT = '64kb';

// createApp builds the gateway with every cross-cutting piece wired in a
// fixed order. main.ts and the tests use the same function, so tests run the
// real middleware, pipes, guards and filter.
//
// Order: correlation id -> JSON body parser (its errors become a contract
// 400) -> request context + request log -> Nest (guards -> pipes -> handler,
// with AllExceptionsFilter around all of it).
export async function createApp(rootModule: Type<unknown>): Promise<INestApplication> {
  const app = await NestFactory.create<NestExpressApplication>(rootModule, {
    bodyParser: false,
    logger: new NestLogger(),
  });
  app.disable('x-powered-by');
  app.use(assignCorrelationId);
  app.use(express.json({ limit: BODY_LIMIT, strict: true }));
  app.use(bodyParseErrors);
  app.use(bindRequestContext);
  app.use(logRequests);
  app.useGlobalPipes(new StrictValidationPipe());
  app.useGlobalFilters(new AllExceptionsFilter());
  app.enableShutdownHooks();
  await app.init();
  return app;
}

// bodyParseErrors: malformed JSON, a body over 64 KiB or an unsupported
// charset becomes a 400 VALIDATION_FAILED in the contract shape, instead of
// the Express HTML error page.
function bodyParseErrors(err: unknown, _req: Request, res: Response, next: NextFunction): void {
  if (!err) {
    next();
    return;
  }
  const type = (err as { type?: unknown }).type;
  const message = type === 'entity.too.large' ? 'request body too large' : 'request body is not valid JSON';
  sendError(res, Errors.validation(message));
}
