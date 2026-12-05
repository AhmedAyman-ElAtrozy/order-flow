'use strict';

// Every non-2xx answer has the contract's error shape: { error, message, correlationId }.
// Messages are fixed strings; no stack trace and no request data is ever echoed.
function sendError(res, req, status, error, message) {
  return res.status(status).json({ error, message, correlationId: req.correlationId });
}

module.exports = { sendError };
