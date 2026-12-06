'use strict';

const pino = require('pino');

// Paths that may hold a secret. Code never logs them on purpose (no headers, no
// bodies, no tokens, no signatures); redaction is the second line of defence if an
// object is logged whole by mistake.
const REDACT = [
  'token',
  '*.token',
  'serviceToken',
  '*.serviceToken',
  'password',
  '*.password',
  'signature',
  '*.signature',
  'secret',
  '*.secret',
  'headers',
  '*.headers',
  'body',
  '*.body',
];

// One JSON logger for the process, on process.stdout (a plain stream, so tests can
// capture it). Request code uses logger.child({ correlationId, orderId }), so every
// line about an order carries both ids.
const logger = pino(
  {
    level: process.env.LOG_LEVEL || 'info',
    base: { service: 'payment-adapter' },
    // Field names shared by all four services (Task 27): timestamp, level, service, message.
    messageKey: 'message',
    timestamp: () => `,"timestamp":"${new Date().toISOString()}"`,
    formatters: { level: (label) => ({ level: label }) },
    redact: { paths: REDACT, censor: '[REDACTED]' },
  },
  process.stdout,
);

module.exports = { logger };
