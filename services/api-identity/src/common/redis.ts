import { Redis } from 'ioredis';
import type { RedisConfig } from './config';
import { logger } from './logger';

export const REDIS = Symbol('REDIS');

// Token bucket, evaluated atomically inside Redis (one round trip, no
// read-then-write race between gateway instances). The clock is Redis's own
// TIME, so instances with skewed clocks share one consistent bucket.
//   KEYS[1] bucket key
//   ARGV[1] capacity (max tokens = burst)
//   ARGV[2] refill rate in tokens per millisecond
//   ARGV[3] cost of this request (1)
// Returns {allowed (1|0), retryAfterMs}.
export const TOKEN_BUCKET_LUA = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2])
local cost = tonumber(ARGV[3])
local b = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(b[1])
local ts = tonumber(b[2])
if tokens == nil or ts == nil then
  tokens = capacity
  ts = now
end
tokens = math.min(capacity, tokens + math.max(0, now - ts) * rate)
local allowed = 0
local retry_ms = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_ms = math.ceil((cost - tokens) / rate)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now))
redis.call('PEXPIRE', KEYS[1], math.ceil(capacity / rate) + 1000)
return {allowed, retry_ms}
`;

export interface RateLimitRedis extends Redis {
  takeToken(key: string, capacity: number, ratePerMs: number, cost: number): Promise<[number, number]>;
}

// createRedis: Redis is optional and never authoritative (rule 15). The
// client never queues commands while disconnected and never retries a
// command, so when Redis is down a call fails within milliseconds and the
// rate limiter fails OPEN instead of making requests wait.
export function createRedis(cfg: RedisConfig): RateLimitRedis {
  const client = new Redis({
    host: cfg.host,
    port: cfg.port,
    password: cfg.password || undefined,
    enableOfflineQueue: false,
    maxRetriesPerRequest: 0,
    connectTimeout: 1000,
    commandTimeout: 250,
    // Keep reconnecting in the background, at most every 2 s.
    retryStrategy: (times) => Math.min(times * 200, 2000),
  });
  let lastLog = 0;
  client.on('error', (err: Error) => {
    // Throttled: a down Redis emits an error on every reconnect attempt.
    const now = Date.now();
    if (now - lastLog > 10000) {
      lastLog = now;
      logger.warn({ event: 'redis_unavailable', err: err.message }, 'redis unavailable');
    }
  });
  client.defineCommand('takeToken', { numberOfKeys: 1, lua: TOKEN_BUCKET_LUA });
  return client as RateLimitRedis;
}
