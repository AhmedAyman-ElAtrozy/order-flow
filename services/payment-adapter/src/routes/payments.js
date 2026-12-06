'use strict';

const express = require('express');
const { sendError } = require('../middleware/errors');
const { UUID_RE } = require('../middleware/correlation');
const { isDbUnavailable } = require('../db');

const FIELDS = ['attemptId', 'orderId', 'amountMinor', 'currency', 'callbackUrl'];

// validatePaymentRequest returns [request, null] or [null, message]. Strict: exactly
// the contract's five fields, UUID ids, a positive safe-integer amount, EGP only (the
// one currency the system uses), and an http(s) callback URL on an allowed origin.
function validatePaymentRequest(body, allowedOrigins) {
  if (body === null || typeof body !== 'object' || Array.isArray(body)) return [null, 'body must be a JSON object'];
  for (const k of Object.keys(body)) if (!FIELDS.includes(k)) return [null, `unknown field ${k}`];
  for (const k of FIELDS) if (!(k in body)) return [null, `${k} is required`];
  const { attemptId, orderId, amountMinor, currency, callbackUrl } = body;
  if (typeof attemptId !== 'string' || !UUID_RE.test(attemptId)) return [null, 'attemptId must be a UUID'];
  if (typeof orderId !== 'string' || !UUID_RE.test(orderId)) return [null, 'orderId must be a UUID'];
  if (typeof amountMinor !== 'number' || !Number.isSafeInteger(amountMinor) || amountMinor < 1) {
    return [null, 'amountMinor must be a positive integer'];
  }
  if (currency !== 'EGP') return [null, 'currency must be EGP'];
  if (typeof callbackUrl !== 'string' || callbackUrl.length > 2048) return [null, 'callbackUrl must be an http(s) URL'];
  let url;
  try {
    url = new URL(callbackUrl);
  } catch {
    return [null, 'callbackUrl must be an http(s) URL'];
  }
  if (url.protocol !== 'http:' && url.protocol !== 'https:') return [null, 'callbackUrl must be an http(s) URL'];
  if (!isAllowedOrigin(url, allowedOrigins)) return [null, 'callbackUrl origin is not allowed'];
  return [{ attemptId: attemptId.toLowerCase(), orderId: orderId.toLowerCase(), amountMinor, currency, callbackUrl }, null];
}

// isAllowedOrigin: same scheme, host and port as one configured origin, and no
// user:password part. Without it, anyone holding the service token could make the adapter
// connect to any host (SSRF) and hand that host a correctly signed callback.
function isAllowedOrigin(url, allowedOrigins) {
  if (url.username || url.password) return false;
  const port = url.port || (url.protocol === 'https:' ? '443' : '80');
  return allowedOrigins.some(
    (o) => o.protocol === url.protocol && o.hostname === url.hostname.toLowerCase() && (o.port === '*' || o.port === port),
  );
}

function hold(ms) {
  return ms > 0 ? new Promise((resolve) => setTimeout(resolve, ms)) : Promise.resolve();
}

function paymentsRouter(service, config) {
  const r = express.Router();

  r.post('/payments', async (req, res) => {
    const [pr, problem] = validatePaymentRequest(req.body, config.callbacks.allowedOrigins);
    if (problem) return sendError(res, req, 400, 'VALIDATION_FAILED', problem);
    req.orderId = pr.orderId;
    req.attemptId = pr.attemptId;
    const log = req.log.child({ orderId: pr.orderId, attemptId: pr.attemptId });
    let result;
    try {
      result = await service.create({ ...pr, correlationId: req.correlationId }, log);
    } catch (err) {
      log.error({ event: 'payment_create_failed', err: err.message, code: err.code }, 'payment create failed');
      return isDbUnavailable(err)
        ? sendError(res, req, 503, 'UPSTREAM_UNAVAILABLE', 'database unavailable')
        : sendError(res, req, 500, 'INTERNAL', 'internal error');
    }
    if (result.kind === 'conflict') {
      log.warn({ event: 'attempt_conflict' }, 'same attemptId with a different orderId, amount or currency');
      return sendError(res, req, 409, 'ATTEMPT_CONFLICT', 'attemptId already used with a different orderId, amountMinor or currency');
    }
    if (result.kind === 'fault') {
      if (result.fault === 'ERROR_500') {
        log.warn({ event: 'simulated_error' }, 'ERROR_THEN_SUCCESS: first try answers 500 and creates nothing');
        return sendError(res, req, 500, 'INTERNAL', 'internal error');
      }
      log.warn({ event: 'simulated_hang', holdMs: result.holdMs }, 'TIMEOUT_NOT_CHARGED: first try hangs and creates nothing');
      await hold(result.holdMs);
      return sendError(res, req, 503, 'UPSTREAM_UNAVAILABLE', 'provider timeout');
    }
    if (result.holdMs > 0) {
      log.warn({ event: 'simulated_slow_response', holdMs: result.holdMs }, 'TIMEOUT_CHARGED: charged, response held');
      await hold(result.holdMs);
    }
    return res.status(200).json({ attemptId: pr.attemptId, status: result.status });
  });

  r.get('/payments/:attemptId', async (req, res) => {
    const id = req.params.attemptId;
    if (!UUID_RE.test(id)) return sendError(res, req, 404, 'NOT_FOUND', 'no such payment');
    req.attemptId = id.toLowerCase();
    let p;
    try {
      p = await service.get(req.attemptId);
    } catch (err) {
      req.log.error({ event: 'payment_get_failed', attemptId: req.attemptId, err: err.message }, 'payment read failed');
      return isDbUnavailable(err)
        ? sendError(res, req, 503, 'UPSTREAM_UNAVAILABLE', 'database unavailable')
        : sendError(res, req, 500, 'INTERNAL', 'internal error');
    }
    if (!p) return sendError(res, req, 404, 'NOT_FOUND', 'no such payment');
    req.orderId = p.orderId;
    return res.status(200).json(p);
  });

  return r;
}

module.exports = { paymentsRouter, validatePaymentRequest };
