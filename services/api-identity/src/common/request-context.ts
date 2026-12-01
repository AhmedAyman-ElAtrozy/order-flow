import { AsyncLocalStorage } from 'node:async_hooks';

// Per-request context, so every log line written while handling a request
// carries its correlationId (and orderId once known) without passing them
// through every function.
export interface RequestContext {
  correlationId: string;
  orderId?: string;
}

export const requestContext = new AsyncLocalStorage<RequestContext>();

export function currentContext(): RequestContext | undefined {
  return requestContext.getStore();
}

// setOrderId records the order a request is about, for later log lines.
export function setOrderId(orderId: string): void {
  const ctx = requestContext.getStore();
  if (ctx) ctx.orderId = orderId;
}
