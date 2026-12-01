import { Injectable } from '@nestjs/common';
import { OrderServiceClient, UpstreamResponse } from '../clients/order-service/order-service.client';
import type { CreateOrderDto } from '../common/dto';

// OrdersService: thin forwards to the Orchestrator, which owns order state
// and ownership checks (rules 1 and 16). Retry policy per call is decided
// HERE, next to the reason it is safe.
@Injectable()
export class OrdersService {
  constructor(private readonly client: OrderServiceClient) {}

  // Safe to retry: the Orchestrator returns the ORIGINAL order for a repeated
  // Idempotency-Key (rule 10), so a create that did land is not duplicated.
  create(authorization: string | undefined, idempotencyKey: string, body: CreateOrderDto): Promise<UpstreamResponse> {
    return this.client.send({
      method: 'POST',
      path: '/orders',
      authorization,
      idempotencyKey,
      body,
      retryOnConnectionFailure: true,
    });
  }

  get(authorization: string | undefined, id: string): Promise<UpstreamResponse> {
    return this.client.send({ method: 'GET', path: `/orders/${id}`, authorization, retryOnConnectionFailure: true });
  }

  history(authorization: string | undefined, id: string): Promise<UpstreamResponse> {
    return this.client.send({ method: 'GET', path: `/orders/${id}/history`, authorization, retryOnConnectionFailure: true });
  }

  // NEVER retried: cancel has no idempotency key, and a reset after the
  // Orchestrator acted would repeat a state-changing call.
  cancel(authorization: string | undefined, id: string): Promise<UpstreamResponse> {
    return this.client.send({ method: 'POST', path: `/orders/${id}/cancel`, authorization, retryOnConnectionFailure: false });
  }
}
