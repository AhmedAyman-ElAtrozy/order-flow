import { randomBytes } from 'node:crypto';
import * as argon2 from 'argon2';

// argon2id with the OWASP minimum parameters: 19 MiB memory, 2 iterations,
// 1 lane. The seed and the dummy hash use the same parameters, so verifying
// against either costs the same time.
export const ARGON2_OPTIONS = {
  type: argon2.argon2id,
  memoryCost: 19456,
  timeCost: 2,
  parallelism: 1,
} as const;

export function hashPassword(password: string): Promise<string> {
  return argon2.hash(password, ARGON2_OPTIONS);
}

// verifyPassword never throws: a malformed hash is just "no match".
export async function verifyPassword(hash: string, password: string): Promise<boolean> {
  try {
    return await argon2.verify(hash, password);
  } catch {
    return false;
  }
}

// newDummyHash hashes a random secret nobody knows. Login verifies against it
// when the username does not exist, so an unknown user costs the same argon2
// work as a wrong password and response timing does not reveal which
// usernames exist.
export function newDummyHash(): Promise<string> {
  return hashPassword(randomBytes(32).toString('base64url'));
}
