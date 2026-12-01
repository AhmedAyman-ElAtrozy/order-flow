import { Injectable } from '@nestjs/common';
import { OrderServiceClient, UpstreamResponse } from '../clients/order-service/order-service.client';

// AdminService: role-checked forwards. The Orchestrator does not implement
// these routes yet (they arrive with the payment tasks), so they are tested
// against a fake upstream only.
@Injectable()
export class AdminService {
  constructor(private readonly client: OrderServiceClient) {}

  exceptions(authorization: string | undefined, limit: number | undefined): Promise<UpstreamResponse> {
    const query = limit === undefined ? '' : `?limit=${limit}`;
    return this.client.send({ method: 'GET', path: `/admin/exceptions${query}`, authorization, retryOnConnectionFailure: true });
  }

  // NEVER retried: reconcile applies a payment outcome (a state change).
  reconcile(authorization: string | undefined, id: string): Promise<UpstreamResponse> {
    return this.client.send({
      method: 'POST',
      path: `/admin/orders/${id}/reconcile`,
      authorization,
      retryOnConnectionFailure: false,
    });
  }
}
