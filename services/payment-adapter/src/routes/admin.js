'use strict';

const express = require('express');
const { sendError } = require('../middleware/errors');
const { UUID_RE } = require('../middleware/correlation');
const { SCENARIOS } = require('../scenarios/scenarioEngine');

// Test API, mounted ONLY when PAYMENT_ENABLE_TEST_API=true (off by default). Without
// the flag these routes do not exist and answer 404 like any unknown path. The service
// token is still required (serviceAuth runs before every route).
//
//   PUT    /admin/scenarios/{orderId}  { "scenario": "DELAYED_SUCCESS", "delayMs": 3000 }  -> 200 same + orderId
//   DELETE /admin/scenarios/{orderId}                                                      -> 204 (404 if none)
function adminRouter(service) {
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

  return r;
}

module.exports = { adminRouter };
