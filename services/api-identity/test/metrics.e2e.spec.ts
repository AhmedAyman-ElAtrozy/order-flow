import { randomUUID } from 'node:crypto';
import type { AddressInfo } from 'node:net';
import type { INestApplication } from '@nestjs/common';
import request from 'supertest';
import { registry, startMetricsServer } from '../src/common/metrics';
import { bootApp } from './helpers';

// Task 27: request metrics carry the route TEMPLATE (never an id), the public app does
// not serve /metrics (rule 17: metrics live on their own internal listener), and the
// metrics listener answers in the Prometheus text format.
describe('metrics', () => {
  let app: INestApplication;
  const http = () => request(app.getHttpServer());

  beforeAll(async () => {
    app = await bootApp();
  });
  afterAll(async () => {
    await app.close();
  });

  it('labels requests with the route template, never the order id', async () => {
    const id = randomUUID();
    expect((await http().get(`/orders/${id}`)).status).toBe(401);
    expect((await http().get(`/no/such/${id}`)).status).toBe(404);
    const text = await registry.metrics();
    expect(text).toContain('gateway_http_requests_total{route="/orders/:id",method="GET",status_class="4xx"}');
    expect(text).toContain('route="unmatched"');
    expect(text).not.toContain(id);
  });

  it('is NOT served on the public port', async () => {
    const r = await http().get('/metrics');
    expect(r.status).toBe(404);
    expect(r.text).not.toContain('gateway_http_requests_total');
  });

  it('serves the text format on its own listener, and only GET /metrics', async () => {
    const server = startMetricsServer('127.0.0.1', 19101);
    try {
      await new Promise((r) => setTimeout(r, 100));
      const port = (server?.address() as AddressInfo).port;
      const ok = await fetch(`http://127.0.0.1:${port}/metrics`);
      expect(ok.status).toBe(200);
      expect(ok.headers.get('content-type')).toContain('text/plain');
      const body = await ok.text();
      expect(body).toContain('# TYPE gateway_http_requests_total counter');
      expect(body).toContain('gateway_process_cpu_seconds_total');
      expect((await fetch(`http://127.0.0.1:${port}/`)).status).toBe(404);
    } finally {
      await new Promise((r) => server?.close(r));
    }
  });
});
