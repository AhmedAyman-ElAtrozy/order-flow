'use strict';

const { randomUUID } = require('node:crypto');

const UUID_RE = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;

// correlation: X-Correlation-Id from the Orchestrator is kept (it is the order's flow
// id); a missing or malformed one is replaced by a new UUID. It is echoed on every
// response and bound to a child logger used by everything this request logs.
function correlation(logger) {
  return (req, res, next) => {
    const sent = req.get('x-correlation-id');
    req.correlationId = typeof sent === 'string' && UUID_RE.test(sent) ? sent.toLowerCase() : randomUUID();
    res.set('X-Correlation-Id', req.correlationId);
    req.log = logger.child({ correlationId: req.correlationId });
    next();
  };
}

// requestLog: one line per request with method, route, status and duration. Never
// headers or bodies.
function requestLog() {
  return (req, res, next) => {
    const started = process.hrtime.bigint();
    res.on('finish', () => {
      const ms = Number(process.hrtime.bigint() - started) / 1e6;
      const fields = { event: 'http_request', method: req.method, path: req.path, status: res.statusCode, durationMs: Math.round(ms) };
      if (req.orderId) fields.orderId = req.orderId;
      if (req.attemptId) fields.attemptId = req.attemptId;
      req.log.info(fields, 'request');
    });
    next();
  };
}

module.exports = { correlation, requestLog, UUID_RE };
