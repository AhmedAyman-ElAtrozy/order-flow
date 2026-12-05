'use strict';

const express = require('express');
const { sendError } = require('../middleware/errors');
const { UUID_RE } = require('../middleware/correlation');
const { SCENARIOS } = require('../scenarios/scenarioEngine');
const { signedHeaders } = require('../webhooks/signer');

// Test API, mounted ONLY when PAYMENT_ENABLE_TEST_API=true (off by default). Without
// the flag these routes do not exist and answer 404 like any unknown path. The service
// token is still required (serviceAuth runs before every route).
//
//   PUT    /admin/scenarios/{orderId}  { "scenario": "DELAYED_SUCCESS", "delayMs": 3000 }  -> 200 same + orderId
//   DELETE /admin/scenarios/{orderId}                                                      -> 204 (404 if none)
//   GET    /admin/charges?attemptId=...      -> { payments: 0|1, charges: 0|1 }
//   GET    /admin/callbacks?attemptId=...    -> { items: [{ providerEventId, status, tries, lastStatus }] }
//   POST   /admin/callbacks/{providerEventId}/send  { "mode": "duplicate" | "forged" | "stale", "staleSeconds": 360 }
//          sends the STORED callback once more, outside the dispatcher: "duplicate" signed
//          correctly (same providerEventId), "forged" signed with a wrong secret, "stale"
//          signed correctly with a timestamp staleSeconds in the past (default 360).
//          -> 200 { "status": <receiver's HTTP status, 0 if unreachable> }
function adminRouter(service, config) {
  const r = express.Router();

  r.put('/admin/scenarios/:orderId', async (req, res) => {
    const orderId = req.params.orderId;
    if (!UUID_RE.test(orderId)) return sendError(res, req, 404, 'NOT_FOUND', 'no such order');
    const b = req.body;
    if (b === null || typeof b !== 'object' || Array.isArray(b)) return sendError(res, req, 400, 'VALIDATION_FAILED', 'body must be a JSON object');
    for (const k of Object.keys(b)) {
      if (k !== 'scenario' && k !== 'delayMs') return sendError(res, req, 400, 'VALIDATION_FAILED', `unknown field ${k}`);
    }
    if (!SCENARIOS.includes(b.scenario)) {
      return sendError(res, req, 400, 'VALIDATION_FAILED', `scenario must be one of ${SCENARIOS.join(', ')}`);
    }
    const delayMs = b.delayMs === undefined || b.delayMs === null ? null : b.delayMs;
    if (delayMs !== null && (!Number.isSafeInteger(delayMs) || delayMs < 0 || delayMs > 600000)) {
      return sendError(res, req, 400, 'VALIDATION_FAILED', 'delayMs must be an integer between 0 and 600000');
    }
    req.orderId = orderId.toLowerCase();
    await service.putOverride(req.orderId, b.scenario, delayMs);
    req.log.info({ event: 'scenario_override_set', orderId: req.orderId, scenario: b.scenario, delayMs }, 'scenario override set');
    return res.status(200).json({ orderId: req.orderId, scenario: b.scenario, delayMs });
  });

  r.delete('/admin/scenarios/:orderId', async (req, res) => {
    const orderId = req.params.orderId;
    if (!UUID_RE.test(orderId)) return sendError(res, req, 404, 'NOT_FOUND', 'no such override');
    req.orderId = orderId.toLowerCase();
    const removed = await service.deleteOverride(req.orderId);
    if (!removed) return sendError(res, req, 404, 'NOT_FOUND', 'no such override');
    return res.status(204).end();
  });

  // The money ledger of an attempt, for end-to-end tests that cannot read this schema.
  r.get('/admin/charges', async (req, res) => {
    const attemptId = String(req.query.attemptId || '');
    if (!UUID_RE.test(attemptId)) return sendError(res, req, 400, 'VALIDATION_FAILED', 'attemptId must be a UUID');
    return res.status(200).json(await service.chargesOf(attemptId.toLowerCase()));
  });

  r.get('/admin/callbacks', async (req, res) => {
    const attemptId = String(req.query.attemptId || '');
    if (!UUID_RE.test(attemptId)) return sendError(res, req, 400, 'VALIDATION_FAILED', 'attemptId must be a UUID');
    return res.status(200).json({ items: await service.listCallbacks(attemptId.toLowerCase()) });
  });

  r.post('/admin/callbacks/:providerEventId/send', async (req, res) => {
    const id = req.params.providerEventId;
    if (!UUID_RE.test(id)) return sendError(res, req, 404, 'NOT_FOUND', 'no such callback');
    const b = req.body || {};
    if (!['duplicate', 'forged', 'stale'].includes(b.mode)) {
      return sendError(res, req, 400, 'VALIDATION_FAILED', 'mode must be duplicate, forged or stale');
    }
    const staleSeconds = b.staleSeconds === undefined ? 360 : b.staleSeconds;
    if (!Number.isSafeInteger(staleSeconds) || staleSeconds < 0 || staleSeconds > 86400) {
      return sendError(res, req, 400, 'VALIDATION_FAILED', 'staleSeconds must be an integer between 0 and 86400');
    }
    const cb = await service.getCallback(id.toLowerCase());
    if (!cb) return sendError(res, req, 404, 'NOT_FOUND', 'no such callback');
    const bytes = Buffer.from(cb.body, 'utf8');
    const secret = b.mode === 'forged' ? 'forged-secret-not-the-real-one-0123456789' : config.callbacks.secret;
    const offset = b.mode === 'stale' ? -staleSeconds : 0;
    let status;
    try {
      const out = await fetch(cb.callback_url, {
        method: 'POST',
        headers: signedHeaders(secret, bytes, cb.correlation_id, offset),
        body: bytes,
        signal: AbortSignal.timeout(config.callbacks.timeoutMs),
      });
      status = out.status;
      await out.arrayBuffer().catch(() => {});
    } catch {
      status = 0; // receiver unreachable
    }
    req.log.info({ event: 'test_callback_sent', providerEventId: cb.provider_event_id, mode: b.mode, status }, 'test API: callback sent');
    return res.status(200).json({ status });
  });

  return r;
}

module.exports = { adminRouter };
