// Configuration from environment variables only. Every variable has a
// documented default except secrets. Nothing here connects to anything.
//
//   GATEWAY_HTTP_HOST       default 0.0.0.0 (compose network; dev.ps1 run-gateway uses 127.0.0.1)
//   GATEWAY_HTTP_PORT       default 3000
//   METRICS_HOST            default 127.0.0.1 (Prometheus /metrics on its own listener, Task 27)
//   METRICS_PORT            default 9101; 0 turns it off. Never the public port (rule 17)
//   IDENTITY_DB_HOST        default 127.0.0.1 (in compose: postgres)
//   IDENTITY_DB_PORT        default 5433      (dev host port; in compose: 5432)
//   IDENTITY_DB_NAME        default orderflow
//   IDENTITY_DB_USER        default identity_svc
//   IDENTITY_DB_PASSWORD    required, no default (from .env, never in git)
//   IDENTITY_DB_MAX_CONNS   default 10
//   JWT_PRIVATE_KEY_PATH    default keys/private.pem (PKCS#8 PEM, RSA >= 2048 bits)
//   JWT_ISSUER              default orderflow-api-identity (must match the Orchestrator)
//   JWT_AUDIENCE            default orderflow              (must match the Orchestrator)
//   JWT_TTL_SECONDS         default 900
//   JWT_LEEWAY_SECONDS      default 30 (clock skew allowed on exp/nbf/iat, same as the Orchestrator)
//   ORCHESTRATOR_BASE_URL   default http://order-orchestrator:8080 (dev.ps1 run-gateway: http://127.0.0.1:8080)
//   ORCHESTRATOR_TIMEOUT_MS default 3000 (ONE deadline for the whole call, retry included)
//   REDIS_HOST              default 127.0.0.1 (in compose: redis)
//   REDIS_PORT              default 6379
//   REDIS_PASSWORD          no default (from .env); empty means no AUTH
//   RATE_LIMIT_ENABLED               default true
//   RATE_LIMIT_KEY_PREFIX            default rl
//   RATE_LIMIT_USER_CAPACITY         default 30  (burst per user id)
//   RATE_LIMIT_USER_REFILL_PER_SEC   default 5   (sustained requests/s per user id)
//   RATE_LIMIT_LOGIN_CAPACITY        default 10  (burst of login attempts per client IP)
//   RATE_LIMIT_LOGIN_REFILL_PER_SEC  default 0.2 (one more login attempt every 5 s)
//   LOG_LEVEL               default info

export interface DbConfig {
  host: string;
  port: number;
  database: string;
  user: string;
  password: string;
  maxConns: number;
}

export interface JwtConfig {
  privateKeyPath: string;
  issuer: string;
  audience: string;
  ttlSeconds: number;
  leewaySeconds: number;
}

export interface OrchestratorConfig {
  baseUrl: string;
  timeoutMs: number;
}

export interface BucketConfig {
  capacity: number;
  refillPerSec: number;
}

export interface RateLimitConfig {
  enabled: boolean;
  keyPrefix: string;
  user: BucketConfig;
  login: BucketConfig;
}

export interface RedisConfig {
  host: string;
  port: number;
  password: string;
}

export interface AppConfig {
  http: { host: string; port: number };
  metrics: { host: string; port: number };
  db: DbConfig;
  jwt: JwtConfig;
  orchestrator: OrchestratorConfig;
  redis: RedisConfig;
  rateLimit: RateLimitConfig;
}

export const CONFIG = Symbol('CONFIG');

type Env = Record<string, string | undefined>;

export class ConfigError extends Error {}

export function loadConfig(env: Env = process.env): AppConfig {
  const errors: string[] = [];
  const str = (key: string, def: string): string => {
    const v = env[key];
    return v !== undefined && v !== '' ? v : def;
  };
  const required = (key: string): string => {
    const v = env[key];
    if (v === undefined || v === '') {
      errors.push(`${key} is required`);
      return '';
    }
    return v;
  };
  const num = (key: string, def: number, min: number, max: number, integer: boolean): number => {
    const raw = env[key];
    if (raw === undefined || raw === '') return def;
    const n = Number(raw);
    if (!Number.isFinite(n) || (integer && !Number.isInteger(n)) || n < min || n > max) {
      errors.push(`${key} must be ${integer ? 'an integer' : 'a number'} between ${min} and ${max}`);
      return def;
    }
    return n;
  };
  const int = (key: string, def: number, min: number, max: number) => num(key, def, min, max, true);
  const bool = (key: string, def: boolean): boolean => {
    const raw = env[key];
    if (raw === undefined || raw === '') return def;
    if (raw === 'true' || raw === '1') return true;
    if (raw === 'false' || raw === '0') return false;
    errors.push(`${key} must be true or false`);
    return def;
  };
  const httpUrl = (key: string, def: string): string => {
    const v = str(key, def);
    try {
      const u = new URL(v);
      if (u.protocol !== 'http:' && u.protocol !== 'https:') throw new Error('scheme');
      return v.replace(/\/+$/, '');
    } catch {
      errors.push(`${key} must be an http(s) URL`);
      return def;
    }
  };

  const config: AppConfig = {
    http: {
      host: str('GATEWAY_HTTP_HOST', '0.0.0.0'),
      port: int('GATEWAY_HTTP_PORT', 3000, 1, 65535),
    },
    metrics: {
      host: str('METRICS_HOST', '127.0.0.1'),
      port: int('METRICS_PORT', 9101, 0, 65535),
    },
    db: {
      host: str('IDENTITY_DB_HOST', '127.0.0.1'),
      port: int('IDENTITY_DB_PORT', 5433, 1, 65535),
      database: str('IDENTITY_DB_NAME', 'orderflow'),
      user: str('IDENTITY_DB_USER', 'identity_svc'),
      password: required('IDENTITY_DB_PASSWORD'),
      maxConns: int('IDENTITY_DB_MAX_CONNS', 10, 1, 1000),
    },
    jwt: {
      privateKeyPath: str('JWT_PRIVATE_KEY_PATH', 'keys/private.pem'),
      issuer: str('JWT_ISSUER', 'orderflow-api-identity'),
      audience: str('JWT_AUDIENCE', 'orderflow'),
      ttlSeconds: int('JWT_TTL_SECONDS', 900, 60, 86400),
      leewaySeconds: int('JWT_LEEWAY_SECONDS', 30, 0, 300),
    },
    orchestrator: {
      baseUrl: httpUrl('ORCHESTRATOR_BASE_URL', 'http://order-orchestrator:8080'),
      timeoutMs: int('ORCHESTRATOR_TIMEOUT_MS', 3000, 100, 60000),
    },
    redis: {
      host: str('REDIS_HOST', '127.0.0.1'),
      port: int('REDIS_PORT', 6379, 1, 65535),
      password: str('REDIS_PASSWORD', ''),
    },
    rateLimit: {
      enabled: bool('RATE_LIMIT_ENABLED', true),
      keyPrefix: str('RATE_LIMIT_KEY_PREFIX', 'rl'),
      user: {
        capacity: int('RATE_LIMIT_USER_CAPACITY', 30, 1, 100000),
        refillPerSec: num('RATE_LIMIT_USER_REFILL_PER_SEC', 5, 0.001, 100000, false),
      },
      login: {
        capacity: int('RATE_LIMIT_LOGIN_CAPACITY', 10, 1, 100000),
        refillPerSec: num('RATE_LIMIT_LOGIN_REFILL_PER_SEC', 0.2, 0.001, 100000, false),
      },
    },
  };
  if (errors.length > 0) {
    // Names only: a value could be a secret.
    throw new ConfigError(`invalid configuration: ${errors.join('; ')}`);
  }
  return config;
}
