import { SetMetadata } from '@nestjs/common';

export const IS_PUBLIC = 'orderflow:isPublic';

// @Public() marks a route that needs no token (only POST /auth/login).
// Every other route is authenticated by default: forgetting a decorator
// fails closed, not open.
export const Public = () => SetMetadata(IS_PUBLIC, true);
