import { SetMetadata } from '@nestjs/common';
import type { Role } from '../users/users.repository';

export const ROLES_KEY = 'orderflow:roles';

// @Roles(...) lists the roles that may call a route (contracts/http.md,
// "Roles and JWT"). A non-public route without @Roles is denied (403).
export const Roles = (...roles: Role[]) => SetMetadata(ROLES_KEY, roles);
