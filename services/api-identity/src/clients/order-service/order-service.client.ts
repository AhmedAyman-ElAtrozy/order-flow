import { Inject, Injectable, OnApplicationShutdown } from '@nestjs/common';
import { Agent, request } from 'undici';
import { AppConfig, CONFIG } from '../../common/config';
import { logger } from '../../common/logger';
import { currentContext } from '../../common/request-context';

export interface UpstreamRequest {
  method: 'GET' | 'POST';
  path: string;
  authorization: string | undefined;
  idempotencyKey?: string;
  body?: unknown;
  // true ONLY for GET and POST /orders (safe to repeat: reads, and creates
  // protected by the Idempotency-Key). Never for cancel or reconcile.
  retryOnConnectionFailure: boolean;
}

export interface UpstreamResponse {
  status: number;
  location?: string;
  body: Buffer;
}

// UpstreamUnavailableError: no usable response (timeout, refused, reset).
// AllExceptionsFilter maps it to 503 UPSTREAM_UNAVAILABLE.
export class UpstreamUnavailableError extends Error {
  constructor(readonly kind: FailureKind) {
    super(`order service unavailable (${kind})`);
    this.name = 'UpstreamUnavailableError';
  }
}

type FailureKind = 'timeout' | 'connection' | 'other';

// Connection failures that happen BEFORE any response arrived. undici
// resolves request() when the response headers arrive, so an error thrown
// by request() itself never follows a response.
const CONNECTION_CODES = new Set(['ECONNREFUSED', 'ECONNRESET', 'UND_ERR_SOCKET', 'EPIPE']);
const TIMEOUT_CODES = new Set(['UND_ERR_CONNECT_TIMEOUT', 'UND_ERR_HEADERS_TIMEOUT', 'UND_ERR_BODY_TIMEOUT', 'ETIMEDOUT']);

// OrderServiceClient forwards public calls to the Orchestrator over HTTP
// (undici). One deadline (ORCHESTRATOR_TIMEOUT_MS, 3 s) covers the whole
// call including a retry, so a client never waits longer than that.
@Injectable()
export class OrderServiceClient implements OnApplicationShutdown {
  private readonly agent: Agent;
  private readonly baseUrl: string;
  private readonly timeoutMs: number;

  constructor(@Inject(CONFIG) config: AppConfig) {
    this.baseUrl = config.orchestrator.baseUrl;
    this.timeoutMs = config.orchestrator.timeoutMs;
    this.agent = new Agent({
      connect: { timeout: this.timeoutMs },
      headersTimeout: this.timeoutMs,
      bodyTimeout: this.timeoutMs,
      keepAliveTimeout: 4000,
    });
  }

  async onApplicationShutdown(): Promise<void> {
    await this.agent.close();
  }

  async send(req: UpstreamRequest): Promise<UpstreamResponse> {
    const signal = AbortSignal.timeout(this.timeoutMs);
    const maxAttempts = req.retryOnConnectionFailure ? 2 : 1;
    const headers: Record<string, string> = {
      accept: 'application/json',
      // Always the gateway's own id (never a client value), so the whole
      // flow shares one correlationId across services.
      'x-correlation-id': currentContext()?.correlationId ?? '',
    };
    // Forwarded UNCHANGED: the Orchestrator re-verifies the JWT itself (rule 16).
    if (req.authorization !== undefined) headers.authorization = req.authorization;
    if (req.idempotencyKey !== undefined) headers['idempotency-key'] = req.idempotencyKey;
    let body: string | undefined;
    if (req.body !== undefined) {
      body = JSON.stringify(req.body);
      headers['content-type'] = 'application/json';
    }

    for (let attempt = 1; ; attempt++) {
      const start = process.hrtime.bigint();
      try {
        const res = await request(`${this.baseUrl}${req.path}`, {
          method: req.method,
          headers,
          body,
          signal,
          dispatcher: this.agent,
        });
        const bytes = Buffer.from(await res.body.arrayBuffer());
        const location = res.headers.location;
        logger.info(
          { event: 'upstream_call', method: req.method, path: req.path, status: res.statusCode, attempt, durationMs: ms(start) },
          'order service call',
        );
        return { status: res.statusCode, location: typeof location === 'string' ? location : undefined, body: bytes };
      } catch (err) {
        const kind: FailureKind = signal.aborted ? 'timeout' : classify(err);
        const retry = kind === 'connection' && attempt < maxAttempts && !signal.aborted;
        logger.warn(
          {
            event: 'upstream_error',
            method: req.method,
            path: req.path,
            attempt,
            kind,
            code: errorCode(err),
            willRetry: retry,
            durationMs: ms(start),
          },
          'order service call failed',
        );
        if (retry) continue;
        throw new UpstreamUnavailableError(kind);
      }
    }
  }
}

function classify(err: unknown): FailureKind {
  const code = errorCode(err);
  if (code && TIMEOUT_CODES.has(code)) return 'timeout';
  if (code && CONNECTION_CODES.has(code)) return 'connection';
  const name = err instanceof Error ? err.name : '';
  if (name === 'TimeoutError' || name === 'AbortError') return 'timeout';
  return 'other';
}

// errorCode looks at the error and its cause (undici wraps socket errors).
function errorCode(err: unknown): string | undefined {
  for (let e: unknown = err, i = 0; e && i < 3; e = (e as { cause?: unknown }).cause, i++) {
    const code = (e as { code?: unknown }).code;
    if (typeof code === 'string') {
      // A socket error whose cause is a reset is still a reset.
      const causeCode = (e as { cause?: { code?: unknown } }).cause?.code;
      return code === 'UND_ERR_SOCKET' && typeof causeCode === 'string' ? causeCode : code;
    }
  }
  return undefined;
}

function ms(start: bigint): number {
  return Math.round(Number(process.hrtime.bigint() - start) / 1e5) / 10;
}
