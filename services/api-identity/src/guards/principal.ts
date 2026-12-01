import type { Request } from 'express';
import type { Principal } from '../auth/token.service';

// The verified caller, attached to the request by JwtAuthGuard. The role
// comes only from the token, never from the body (rule 16).
export type AuthedRequest = Request & { principal?: Principal };

export function principalOf(req: Request): Principal | undefined {
  return (req as AuthedRequest).principal;
}
