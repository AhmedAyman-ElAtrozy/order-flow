import { createServer, type Server } from 'node:http';
import type { Pool } from 'pg';
import { Counter, Gauge, Histogram, Registry, collectDefaultMetrics } from 'prom-client';
import { logger } from './logger';

// Prometheus metrics of the gateway (Task 27). Labels are low-cardinality only: route
// TEMPLATE ("/orders/:id"), method, status class, bucket. Never a user id, an order id or
// a path. They are served on their own listener (METRICS_HOST:METRICS_PORT, default
// 127.0.0.1:9101), never on the public port (rule 17).
export const registry = new Registry();
collectDefaultMetrics({ register: registry, prefix: 'gateway_' });

export const httpRequests = new Counter({
  name: 'gateway_http_requests_total',
  help: 'HTTP requests by route template, method and status class.',
  labelNames: ['route', 'method', 'status_class'] as const,
  registers: [registry],
});
export const httpDuration = new Histogram({
  name: 'gateway_http_request_duration_seconds',
  help: 'HTTP request duration by route template, method and status class.',
  labelNames: ['route', 'method', 'status_class'] as const,
  buckets: [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5],
  registers: [registry],
});
export const rateLimitRejections = new Counter({
  name: 'gateway_rate_limit_rejections_total',
  help: 'Requests answered 429, by bucket (user, login).',
  labelNames: ['bucket'] as const,
  registers: [registry],
});
export const rateLimitFailOpen = new Counter({
  name: 'gateway_rate_limit_fail_open_total',
  help: 'Requests allowed without a rate-limit decision because Redis was unavailable (rule 15: fail open).',
  registers: [registry],
});

let pool: Pool | undefined;
new Gauge({
  name: 'gateway_db_pool_connections',
  help: 'Database pool connections by state (total, idle, waiting clients).',
  labelNames: ['state'] as const,
  registers: [registry],
  collect() {
    if (!pool) return;
    this.set({ state: 'total' }, pool.totalCount);
    this.set({ state: 'idle' }, pool.idleCount);
    this.set({ state: 'waiting' }, pool.waitingCount);
  },
});

export function watchPool(p: Pool): void {
  pool = p;
}

const METHODS = new Set(['GET', 'POST', 'PUT', 'DELETE', 'PATCH', 'HEAD', 'OPTIONS']);
export function methodLabel(m: string): string {
  return METHODS.has(m) ? m : 'OTHER';
}
export function statusClass(code: number): string {
  return `${Math.min(5, Math.max(1, Math.floor(code / 100)))}xx`;
}

// startMetricsServer serves GET /metrics only; anything else is 404. port 0 = off.
export function startMetricsServer(host: string, port: number): Server | undefined {
  if (port === 0) return undefined;
  const server = createServer((req, res) => {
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
      .catch((err: unknown) => {
        logger.warn({ event: 'metrics_failed', err: err instanceof Error ? err.message : String(err) }, 'metrics scrape failed');
        res.writeHead(500).end();
      });
  });
  server.on('error', (err) => logger.error({ event: 'metrics_listener_error', err: err.message }, 'metrics listener failed'));
  server.listen(port, host, () => logger.info({ host, port }, 'metrics listening'));
  return server;
}
