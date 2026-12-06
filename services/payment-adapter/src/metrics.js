'use strict';

const http = require('node:http');
const { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } = require('prom-client');
const { logger } = require('./logger');

// Prometheus metrics of the payment adapter (Task 27). Labels are low-cardinality only:
// route TEMPLATE ("/payments/:attemptId"), method, status class, status, scenario. Never an
// attemptId or orderId. Served on their own listener (METRICS_HOST:METRICS_PORT, default
// 127.0.0.1:9104), never on the API port.
const registry = new Registry();
collectDefaultMetrics({ register: registry, prefix: 'payment_adapter_' });

const httpRequests = new Counter({
  name: 'payment_adapter_http_requests_total',
  help: 'HTTP requests by route template, method and status class.',
  labelNames: ['route', 'method', 'status_class'],
  registers: [registry],
});
const httpDuration = new Histogram({
  name: 'payment_adapter_http_request_duration_seconds',
  help: 'HTTP request duration by route template, method and status class.',
  labelNames: ['route', 'method', 'status_class'],
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
  registers: [registry],
});
const charges = new Counter({
  name: 'payment_adapter_charges_total',
  help: 'Charges written (money moved): one per CONFIRMED payment.',
  registers: [registry],
});
const paymentsCreated = new Counter({
  name: 'payment_adapter_payments_created_total',
  help: 'Payments created, by scenario.',
  labelNames: ['scenario'],
  registers: [registry],
});
const callbacksUndelivered = new Counter({
  name: 'payment_adapter_callbacks_undelivered_total',
  help: 'Callbacks still undelivered after the alert threshold of tries (10 by default); counted once per callback.',
  registers: [registry],
});
const callbacksDelivered = new Counter({
  name: 'payment_adapter_callbacks_delivered_total',
  help: 'Callbacks accepted by the receiver (200).',
  registers: [registry],
});

// Gauges read from the database at scrape time (exact, nothing to keep in sync).
let pool;
const callbacksByStatus = new Gauge({
  name: 'payment_adapter_callbacks',
  help: 'Callbacks by status: PENDING (still to deliver), DEAD (rejected by the receiver, never retried), DELIVERED.',
  labelNames: ['status'],
  registers: [registry],
  async collect() {
    if (!pool) return;
    for (const s of ['PENDING', 'DEAD', 'DELIVERED']) this.set({ status: s }, 0);
    try {
      const r = await pool.query('SELECT status, count(*)::int AS n FROM payments.callbacks GROUP BY status');
      for (const row of r.rows) this.set({ status: row.status }, row.n);
      dbUp.set(1);
    } catch (err) {
      dbUp.set(0);
      logger.warn({ event: 'metrics_db_failed', err: err.message }, 'metrics: database gauges unavailable');
    }
  },
});
const dbUp = new Gauge({ name: 'payment_adapter_metrics_db_up', help: '1 if the scrape-time database query succeeded.', registers: [registry] });
new Gauge({
  name: 'payment_adapter_db_pool_connections',
  help: 'Database pool connections by state (total, idle, waiting clients).',
  labelNames: ['state'],
  registers: [registry],
  collect() {
    if (!pool) return;
    this.set({ state: 'total' }, pool.totalCount);
    this.set({ state: 'idle' }, pool.idleCount);
    this.set({ state: 'waiting' }, pool.waitingCount);
  },
});

function watchPool(p) {
  pool = p;
}

const METHODS = new Set(['GET', 'POST', 'PUT', 'DELETE', 'PATCH', 'HEAD', 'OPTIONS']);

// requestMetrics: Express middleware; the route template is known once the response ends.
function requestMetrics() {
  return (req, res, next) => {
    const start = process.hrtime.bigint();
    res.on('finish', () => {
      const route = req.route && typeof req.route.path === 'string' ? `${req.baseUrl || ''}${req.route.path}` : 'unmatched';
      const labels = {
        route,
        method: METHODS.has(req.method) ? req.method : 'OTHER',
        status_class: `${Math.min(5, Math.max(1, Math.floor(res.statusCode / 100)))}xx`,
      };
      httpRequests.inc(labels);
      httpDuration.observe(labels, Number(process.hrtime.bigint() - start) / 1e9);
    });
    next();
  };
}

// startMetricsServer serves GET /metrics only; port 0 means off (tests use their own).
function startMetricsServer(host, port) {
  if (!port) return undefined;
  const server = http.createServer((req, res) => {
    if (req.method !== 'GET' || req.url !== '/metrics') {
      res.writeHead(404).end();
      return;
    }
    registry
      .metrics()
      .then((text) => {
        res.writeHead(200, { 'Content-Type': registry.contentType });
        res.end(text);
      })
      .catch((err) => {
        logger.warn({ event: 'metrics_failed', err: err.message }, 'metrics scrape failed');
        res.writeHead(500).end();
      });
  });
  server.on('error', (err) => logger.error({ event: 'metrics_listener_error', err: err.message }, 'metrics listener failed'));
  server.listen(port, host, () => logger.info({ event: 'metrics_listening', host, port }, 'metrics listening'));
  return server;
}

module.exports = {
  registry,
  charges,
  paymentsCreated,
  callbacksUndelivered,
  callbacksDelivered,
  callbacksByStatus,
  watchPool,
  requestMetrics,
  startMetricsServer,
};
