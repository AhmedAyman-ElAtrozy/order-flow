// ApiError is an error that already knows its public response
// (contracts/http.md, "Error format"). Anything thrown that is not an
// ApiError becomes 500 INTERNAL in AllExceptionsFilter.
export type PublicStatus = 400 | 401 | 403 | 404 | 409 | 429 | 500 | 503;

export const PUBLIC_STATUSES: readonly number[] = [400, 401, 403, 404, 409, 429, 500, 503];

export class ApiError extends Error {
  constructor(
    readonly status: PublicStatus,
    readonly code: string,
    message: string,
    readonly headers: Record<string, string> = {},
  ) {
    super(message);
    this.name = 'ApiError';
  }
}

export const MSG_INTERNAL = 'internal error';

export const Errors = {
  validation: (message: string) => new ApiError(400, 'VALIDATION_FAILED', message),
  unauthenticated: () => new ApiError(401, 'UNAUTHENTICATED', 'missing or invalid token'),
  invalidCredentials: () => new ApiError(401, 'INVALID_CREDENTIALS', 'invalid username or password'),
  forbidden: () => new ApiError(403, 'FORBIDDEN', 'this role may not call this endpoint'),
  notFound: () => new ApiError(404, 'NOT_FOUND', 'not found'),
  upstreamUnavailable: () =>
    new ApiError(503, 'UPSTREAM_UNAVAILABLE', 'a dependency is unavailable, retry later'),
  internal: () => new ApiError(500, 'INTERNAL', MSG_INTERNAL),
};
