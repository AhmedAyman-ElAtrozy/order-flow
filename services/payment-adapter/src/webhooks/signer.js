'use strict';

const { createHmac } = require('node:crypto');

// sign returns the X-OF-Signature value: lowercase hex of
// HMAC-SHA256(secret, timestamp + "." + rawBody) over EXACTLY the bytes sent
// (contracts/http.md, rule 12).
function sign(secret, timestamp, rawBody) {
  return createHmac('sha256', secret).update(`${timestamp}.`, 'utf8').update(rawBody).digest('hex');
}

// nowSeconds is the X-OF-Timestamp value: unix time in whole seconds, as a decimal
// string. Taken fresh for EVERY try, so a retry after more than 5 minutes still
// passes the receiver's skew check.
function nowSeconds(offsetSeconds = 0) {
  return String(Math.floor(Date.now() / 1000) + offsetSeconds);
}

// signedHeaders builds the three callback headers for one try.
function signedHeaders(secret, rawBody, correlationId, offsetSeconds = 0) {
  const timestamp = nowSeconds(offsetSeconds);
  const headers = {
    'Content-Type': 'application/json',
    'X-OF-Timestamp': timestamp,
    'X-OF-Signature': sign(secret, timestamp, rawBody),
  };
  if (correlationId) headers['X-Correlation-Id'] = correlationId;
  return headers;
}

module.exports = { sign, nowSeconds, signedHeaders };
