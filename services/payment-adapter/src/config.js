'use strict';

// Configuration from environment variables only. Every variable has a documented
// default except secrets. Nothing here connects to anything.
//
//   PAYMENT_HTTP_HOST            default 0.0.0.0 (compose network; dev.ps1 run-payment-adapter uses 127.0.0.1)
//   PAYMENT_HTTP_PORT            default 8080 (contracts/http.md base URL; dev.ps1 uses 8083 on the host)
//   PAYMENTS_DB_HOST             default 127.0.0.1 (in compose: postgres)
//   PAYMENTS_DB_PORT             default 5433      (dev host port; in compose: 5432)
//   PAYMENTS_DB_NAME             default orderflow
//   PAYMENTS_DB_USER             default payments_svc
//   PAYMENTS_DB_PASSWORD         required, no default (from .env, never in git)
//   PAYMENTS_DB_MAX_CONNS        default 10
//   PAYMENT_SERVICE_TOKEN        required, at least 16 characters (shared with the Orchestrator)
//   PAYMENT_ENABLE_TEST_API      default false; true mounts PUT/DELETE /admin/scenarios/{orderId}
//   PAYMENT_DEFAULT_SCENARIO     default SUCCESS (used when no override and no amount rule applies)
//   PAYMENT_DELAYED_OUTCOME_MS   default 3000 (DELAYED_SUCCESS / DELAYED_FAIL: PENDING for this long)
//   PAYMENT_TIMEOUT_DELAY_MS     default 5000 (TIMEOUT_*: how long the response is held, > the 3 s client timeout)
//   PAYMENT_WORKER_INTERVAL_MS   default 500  (delayed-outcome worker poll interval)
//   PAYMENT_WORKER_MAX_BACKOFF_MS default 30000 (worker back-off cap after database errors)
//   PAYMENT_CALLBACK_SECRET      required, at least 32 characters (HMAC key shared with the Orchestrator)
//   PAYMENT_CALLBACK_DISPATCH_ENABLED default true (false: callbacks are stored but not sent; tests of lost callbacks)
//   PAYMENT_CALLBACK_TIMEOUT_MS  default 3000 (one try)
//   PAYMENT_CALLBACK_INTERVAL_MS default 250  (dispatcher poll when nothing is due)
//   PAYMENT_CALLBACK_RETRY_BASE_MS default 1000 (first back-off; doubles per try)
//   PAYMENT_CALLBACK_MAX_BACKOFF_MS default 60000 (back-off cap; retries never stop)
//   PAYMENT_CALLBACK_LEASE_MS    default 30000 (a claimed row is retried after this if its sender died)
//   PAYMENT_CALLBACK_ALERT_AFTER_TRIES default 10 (ERROR log + payment_adapter_callbacks_undelivered_total once)
//   PAYMENT_CALLBACK_ALLOWED_ORIGINS default http://order-orchestrator:8080 (comma-separated origins a
//                                callbackUrl may point to: scheme://host:port, port may be * for tests;
//                                anything else is 400, so the adapter never signs a callback for, or
//                                connects to, a host nobody configured: Task 25, attack D4)
//   METRICS_HOST                 default 127.0.0.1 (Prometheus /metrics on its own listener, Task 27)
//   METRICS_PORT                 default 9104; 0 turns it off (tests run many adapters at once)
//   LOG_LEVEL                    default info

const { SCENARIOS } = require('./scenarios/scenarioEngine');

function str(env, name, def) {
  const v = env[name];
  return v === undefined || v === '' ? def : v;
}

function int(env, name, def, min, max) {
  const raw = str(env, name, undefined);
  if (raw === undefined) return def;
  if (!/^\d+$/.test(raw)) throw new Error(`${name} must be a whole number, got "${raw}"`);
  const n = Number(raw);
  if (n < min || n > max) throw new Error(`${name} must be between ${min} and ${max}`);
  return n;
}

function bool(env, name, def) {
  const raw = str(env, name, undefined);
  if (raw === undefined) return def;
  if (raw === 'true') return true;
  if (raw === 'false') return false;
  throw new Error(`${name} must be true or false`);
}

// parseOrigins turns "http://a:8080,http://127.0.0.1:*" into [{protocol, hostname, port}].
// A malformed entry fails startup instead of silently allowing nothing (or everything).
function parseOrigins(raw) {
  const out = [];
  for (const entry of raw.split(',').map((s) => s.trim()).filter(Boolean)) {
    const m = /^(https?):\/\/([A-Za-z0-9.-]+):(\d{1,5}|\*)$/.exec(entry);
    if (!m) throw new Error(`PAYMENT_CALLBACK_ALLOWED_ORIGINS: "${entry}" is not scheme://host:port (port may be *)`);
    out.push({ protocol: `${m[1]}:`, hostname: m[2].toLowerCase(), port: m[3] });
  }
  if (out.length === 0) throw new Error('PAYMENT_CALLBACK_ALLOWED_ORIGINS must list at least one origin');
  return out;
}

function loadConfig(env = process.env) {
  const password = str(env, 'PAYMENTS_DB_PASSWORD', '');
  if (!password) throw new Error('PAYMENTS_DB_PASSWORD is required (from .env)');
  const token = str(env, 'PAYMENT_SERVICE_TOKEN', '');
  if (token.length < 16) throw new Error('PAYMENT_SERVICE_TOKEN is required and must have at least 16 characters');
  const callbackSecret = str(env, 'PAYMENT_CALLBACK_SECRET', '');
  if (callbackSecret.length < 32) throw new Error('PAYMENT_CALLBACK_SECRET is required and must have at least 32 characters');
  const defaultScenario = str(env, 'PAYMENT_DEFAULT_SCENARIO', 'SUCCESS');
  if (!SCENARIOS.includes(defaultScenario)) {
    throw new Error(`PAYMENT_DEFAULT_SCENARIO must be one of ${SCENARIOS.join(', ')}`);
  }
  return {
    http: {
      host: str(env, 'PAYMENT_HTTP_HOST', '0.0.0.0'),
      port: int(env, 'PAYMENT_HTTP_PORT', 8080, 0, 65535),
    },
    db: {
      host: str(env, 'PAYMENTS_DB_HOST', '127.0.0.1'),
      port: int(env, 'PAYMENTS_DB_PORT', 5433, 1, 65535),
      database: str(env, 'PAYMENTS_DB_NAME', 'orderflow'),
      user: str(env, 'PAYMENTS_DB_USER', 'payments_svc'),
      password,
      maxConns: int(env, 'PAYMENTS_DB_MAX_CONNS', 10, 1, 100),
      applicationName: str(env, 'PAYMENTS_DB_APPLICATION_NAME', 'payment-adapter'),
    },
    serviceToken: token,
    metrics: { host: str(env, 'METRICS_HOST', '127.0.0.1'), port: int(env, 'METRICS_PORT', 9104, 0, 65535) },
    enableTestApi: bool(env, 'PAYMENT_ENABLE_TEST_API', false),
    defaultScenario,
    delayedOutcomeMs: int(env, 'PAYMENT_DELAYED_OUTCOME_MS', 3000, 0, 3600000),
    timeoutDelayMs: int(env, 'PAYMENT_TIMEOUT_DELAY_MS', 5000, 0, 600000),
    callbacks: {
      secret: callbackSecret,
      dispatchEnabled: bool(env, 'PAYMENT_CALLBACK_DISPATCH_ENABLED', true),
      timeoutMs: int(env, 'PAYMENT_CALLBACK_TIMEOUT_MS', 3000, 100, 60000),
      intervalMs: int(env, 'PAYMENT_CALLBACK_INTERVAL_MS', 250, 10, 60000),
      retryBaseMs: int(env, 'PAYMENT_CALLBACK_RETRY_BASE_MS', 1000, 10, 600000),
      maxBackoffMs: int(env, 'PAYMENT_CALLBACK_MAX_BACKOFF_MS', 60000, 100, 3600000),
      leaseMs: int(env, 'PAYMENT_CALLBACK_LEASE_MS', 30000, 1000, 600000),
      alertAfterTries: int(env, 'PAYMENT_CALLBACK_ALERT_AFTER_TRIES', 10, 1, 1000),
      allowedOrigins: parseOrigins(str(env, 'PAYMENT_CALLBACK_ALLOWED_ORIGINS', 'http://order-orchestrator:8080')),
    },
    worker: {
      intervalMs: int(env, 'PAYMENT_WORKER_INTERVAL_MS', 500, 10, 60000),
      maxBackoffMs: int(env, 'PAYMENT_WORKER_MAX_BACKOFF_MS', 30000, 100, 600000),
    },
  };
}

module.exports = { loadConfig, parseOrigins };
