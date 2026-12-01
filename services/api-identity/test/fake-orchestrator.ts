import { createServer, IncomingMessage, Server, ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';

export interface Seen {
  method: string;
  url: string;
  headers: IncomingMessage['headers'];
  body: string;
}

// Behaviour for one request: reply, hang, or reset the TCP connection
// before sending any response byte.
export type Behaviour =
  | { kind: 'reply'; status: number; body?: unknown; raw?: string; headers?: Record<string, string> }
  | { kind: 'hang'; ms: number }
  | { kind: 'reset' };

// FakeOrchestrator: a real HTTP server on a random loopback port. Tests queue
// behaviours; each incoming request takes the next one (or the fallback).
export class FakeOrchestrator {
  readonly seen: Seen[] = [];
  private queue: Behaviour[] = [];
  private fallback: Behaviour = { kind: 'reply', status: 200, body: {} };
  private server: Server;

  constructor() {
    this.server = createServer((req, res) => this.handle(req, res));
  }

  async start(): Promise<string> {
    await new Promise<void>((resolve) => this.server.listen(0, '127.0.0.1', resolve));
    return `http://127.0.0.1:${(this.server.address() as AddressInfo).port}`;
  }

  async stop(): Promise<void> {
    this.server.closeAllConnections();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }

  reset(fallback?: Behaviour): void {
    this.seen.length = 0;
    this.queue = [];
    if (fallback) this.fallback = fallback;
  }

  next(...b: Behaviour[]): void {
    this.queue.push(...b);
  }

  private handle(req: IncomingMessage, res: ServerResponse): void {
    const chunks: Buffer[] = [];
    req.on('data', (c: Buffer) => chunks.push(c));
    req.on('end', () => {
      this.seen.push({ method: req.method ?? '', url: req.url ?? '', headers: req.headers, body: Buffer.concat(chunks).toString('utf8') });
      const b = this.queue.shift() ?? this.fallback;
      if (b.kind === 'reset') {
        // RST, not FIN: the client sees ECONNRESET before any response.
        req.socket.resetAndDestroy();
        return;
      }
      if (b.kind === 'hang') {
        const t = setTimeout(() => res.writeHead(200).end('{}'), b.ms);
        res.on('close', () => clearTimeout(t));
        return;
      }
      res.writeHead(b.status, { 'content-type': 'application/json', ...b.headers });
      res.end(b.raw ?? JSON.stringify(b.body ?? {}));
    });
  }
}

export const ORDER_ID = '7d9f3a52-1c4e-4b8a-9e21-5f0c8d3b6a14';

export const ORDER_BODY = {
  orderId: ORDER_ID,
  customerId: '3f1c9e2a-6b7d-4e58-a1c3-9d2e4f6b8a01',
  status: 'PENDING',
  statusReason: null,
  cancelRequested: false,
  items: [{ sku: 'SKU-KEYBOARD-01', quantity: 2, unitPriceMinor: 125000 }],
  totalMinor: 250000,
  currency: 'EGP',
  createdAt: '2026-11-22T10:15:30.123Z',
  updatedAt: '2026-11-22T10:15:30.123Z',
};
