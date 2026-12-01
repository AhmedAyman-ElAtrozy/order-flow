import { ConfigError, loadConfig } from './config';

describe('loadConfig', () => {
  it('applies documented defaults', () => {
    const c = loadConfig({ IDENTITY_DB_PASSWORD: 'pw' });
    expect(c.http).toEqual({ host: '0.0.0.0', port: 3000 });
    expect(c.db).toMatchObject({ host: '127.0.0.1', port: 5433, database: 'orderflow', user: 'identity_svc' });
    expect(c.jwt).toEqual({
      privateKeyPath: 'keys/private.pem',
      issuer: 'orderflow-api-identity',
      audience: 'orderflow',
      ttlSeconds: 900,
      leewaySeconds: 30,
    });
  });

  it('fails on a missing secret and names the variable, never a value', () => {
    expect(() => loadConfig({ GATEWAY_HTTP_PORT: 'abc' })).toThrow(ConfigError);
    try {
      loadConfig({ GATEWAY_HTTP_PORT: 'abc', JWT_ISSUER: 'top-secret-value' });
    } catch (e) {
      expect((e as Error).message).toContain('IDENTITY_DB_PASSWORD is required');
      expect((e as Error).message).toContain('GATEWAY_HTTP_PORT');
      expect((e as Error).message).not.toContain('top-secret-value');
    }
  });
});
