'use strict';

const express = require('express');
const { correlation, requestLog } = require('./middleware/correlation');
const { serviceAuth } = require('./middleware/serviceAuth');
const { sendError } = require('./middleware/errors');
const { requestMetrics } = require('./metrics');
const { paymentsRouter } = require('./routes/payments');
const { adminRouter } = require('./routes/admin');

// createApp wires the HTTP surface. Order matters:
//   1. correlation id + child logger (so even a 401 or a bad-JSON 400 carries it)
//   2. request log (one line per request, never headers or bodies)
//   3. service token on EVERY route, the test API included
//   4. JSON body (64 KiB, objects and arrays only) and its error handler
//   5. routes; the test API only when enabled; then a contract-shaped 404
function createApp({ config, service, logger }) {
  const app = express();
  app.disable('x-powered-by');
  app.set('etag', false);
  app.use(correlation(logger));
  app.use(requestLog());
  app.use(requestMetrics()); // route template + status class, after the response
  app.use(serviceAuth(config.serviceToken));
  app.use(express.json({ limit: '64kb', strict: true }));
  // body-parser errors (bad JSON, too large) become the contract's 400, not an HTML page
  app.use((err, req, res, next) => {
    if (err && (err.type === 'entity.parse.failed' || err.type === 'entity.too.large' || err.status === 400)) {
      return sendError(res, req, 400, 'VALIDATION_FAILED', err.type === 'entity.too.large' ? 'body too large' : 'malformed JSON body');
    }
    return next(err);
  });
  app.use(paymentsRouter(service, config));
  if (config.enableTestApi) app.use(adminRouter(service, config));
  app.use((req, res) => sendError(res, req, 404, 'NOT_FOUND', 'no such route'));
  // anything unexpected: 500 with the generic message; details only in the log
  app.use((err, req, res, _next) => {
    req.log.error({ event: 'unhandled_error', err: err.message }, 'unhandled error');
    if (res.headersSent) return undefined;
    return sendError(res, req, 500, 'INTERNAL', 'internal error');
  });
  return app;
}

module.exports = { createApp };
