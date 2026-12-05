'use strict';

const { createHash, timingSafeEqual } = require('node:crypto');
const { sendError } = require('./errors');

// serviceAuth: every route needs X-Service-Token (contracts/http.md section 3).
// Both values are hashed to 32 bytes first, so timingSafeEqual always compares equal
// lengths and the comparison time does not depend on where the strings differ or on
// the length of the token sent. The token is never logged.
function serviceAuth(expectedToken) {
  const expected = createHash('sha256').update(expectedToken, 'utf8').digest();
  return (req, res, next) => {
    const sent = req.get('x-service-token');
    const ok =
      typeof sent === 'string' &&
      sent.length > 0 &&
      timingSafeEqual(createHash('sha256').update(sent, 'utf8').digest(), expected);
    if (!ok) {
      req.log.warn({ event: 'service_auth_failed', tokenPresent: typeof sent === 'string' }, 'missing or wrong service token');
      return sendError(res, req, 401, 'UNAUTHENTICATED', 'missing or invalid service token');
    }
    return next();
  };
}

module.exports = { serviceAuth };
