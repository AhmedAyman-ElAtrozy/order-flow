import { createPublicKey, createPrivateKey, KeyObject, sign, verify } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { Inject, Injectable } from '@nestjs/common';
import { AppConfig, CONFIG } from '../common/config';
import { ROLES, Role } from '../users/users.repository';

export interface Principal {
  userId: string;
  role: Role;
}

export interface IssuedToken {
  accessToken: string;
  tokenType: 'Bearer';
  expiresIn: number;
}

// InvalidTokenError carries a reason for the LOG only. Every rejection gives
// the client the same 401 body, so a caller cannot probe which check failed.
export class InvalidTokenError extends Error {}

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const B64URL_RE = /^[A-Za-z0-9_-]+$/;

// TokenService signs and verifies RS256 JWTs with Node's crypto only
// (ADR-021). RS256 = RSASSA-PKCS1-v1_5 with SHA-256, which is what
// crypto.sign('sha256', ..., rsaKey) produces. The verifier mirrors the
// Orchestrator's (ADR-019), so a token accepted here is accepted there.
@Injectable()
export class TokenService {
  private readonly privateKey: KeyObject;
  private readonly publicKey: KeyObject;
  private readonly issuer: string;
  private readonly audience: string;
  private readonly ttl: number;
  private readonly leeway: number;

  constructor(@Inject(CONFIG) config: AppConfig) {
    const pem = readFileSync(resolve(config.jwt.privateKeyPath), 'utf8');
    this.privateKey = createPrivateKey(pem);
    const bits = this.privateKey.asymmetricKeyDetails?.modulusLength ?? 0;
    if (this.privateKey.asymmetricKeyType !== 'rsa' || bits < 2048) {
      throw new Error('JWT private key must be RSA with at least 2048 bits');
    }
    this.publicKey = createPublicKey(this.privateKey);
    this.issuer = config.jwt.issuer;
    this.audience = config.jwt.audience;
    this.ttl = config.jwt.ttlSeconds;
    this.leeway = config.jwt.leewaySeconds;
  }

  issue(userId: string, role: Role, nowSeconds = Math.floor(Date.now() / 1000)): IssuedToken {
    const header = b64json({ alg: 'RS256', typ: 'JWT' });
    const payload = b64json({
      sub: userId,
      role,
      iss: this.issuer,
      aud: this.audience,
      iat: nowSeconds,
      exp: nowSeconds + this.ttl,
    });
    const signingInput = `${header}.${payload}`;
    const signature = sign('sha256', Buffer.from(signingInput), this.privateKey).toString('base64url');
    return { accessToken: `${signingInput}.${signature}`, tokenType: 'Bearer', expiresIn: this.ttl };
  }

  // verify checks, in this order: shape, header alg (exactly RS256, which
  // refuses "none" and HS256-with-the-public-key), signature over the exact
  // bytes received, then claims. Claims are parsed only after the signature
  // verifies, so unauthenticated input never reaches the claim logic.
  verify(token: string, nowSeconds = Math.floor(Date.now() / 1000)): Principal {
    const parts = token.split('.');
    if (parts.length !== 3 || !parts.every((p) => B64URL_RE.test(p))) {
      throw new InvalidTokenError('malformed token');
    }
    const [h, p, s] = parts as [string, string, string];
    const header = parseJson(h, 'header');
    if (header.alg !== 'RS256') throw new InvalidTokenError(`alg not allowed: ${String(header.alg)}`);
    if (header.crit !== undefined) throw new InvalidTokenError('crit header not supported');

    const ok = verify('sha256', Buffer.from(`${h}.${p}`), this.publicKey, Buffer.from(s, 'base64url'));
    if (!ok) throw new InvalidTokenError('bad signature');

    const c = parseJson(p, 'payload');
    if (c.iss !== this.issuer) throw new InvalidTokenError('wrong issuer');
    const aud = c.aud;
    const audOk = aud === this.audience || (Array.isArray(aud) && aud.includes(this.audience));
    if (!audOk) throw new InvalidTokenError('wrong audience');
    if (typeof c.exp !== 'number') throw new InvalidTokenError('exp missing');
    if (nowSeconds > c.exp + this.leeway) throw new InvalidTokenError('expired');
    if (c.nbf !== undefined && (typeof c.nbf !== 'number' || nowSeconds + this.leeway < c.nbf)) {
      throw new InvalidTokenError('not yet valid');
    }
    if (c.iat !== undefined && (typeof c.iat !== 'number' || c.iat > nowSeconds + this.leeway)) {
      throw new InvalidTokenError('issued in the future');
    }
    if (typeof c.sub !== 'string' || !UUID_RE.test(c.sub)) throw new InvalidTokenError('sub is not a UUID');
    if (typeof c.role !== 'string' || !(ROLES as readonly string[]).includes(c.role)) {
      throw new InvalidTokenError('unknown role');
    }
    return { userId: c.sub.toLowerCase(), role: c.role as Role };
  }
}

function b64json(v: unknown): string {
  return Buffer.from(JSON.stringify(v)).toString('base64url');
}

function parseJson(part: string, what: string): Record<string, unknown> {
  let v: unknown;
  try {
    v = JSON.parse(Buffer.from(part, 'base64url').toString('utf8'));
  } catch {
    throw new InvalidTokenError(`${what} is not JSON`);
  }
  if (typeof v !== 'object' || v === null || Array.isArray(v)) throw new InvalidTokenError(`${what} is not an object`);
  return v as Record<string, unknown>;
}
