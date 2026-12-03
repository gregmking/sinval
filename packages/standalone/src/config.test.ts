import { describe, expect, it } from 'vitest';
import { StandaloneConfigError, resolveConfig } from './config.js';

const base = {
  SINVAL_DATABASE_URL: 'postgres://owner@db/app',
  SINVAL_AUTH_MODE: 'forward',
  SINVAL_FORWARD_AUTH_URL: 'http://app/whoami',
};

describe('resolveConfig', () => {
  it('fills in defaults', () => {
    const c = resolveConfig({}, base);
    expect(c).toMatchObject({
      databaseUrl: 'postgres://owner@db/app',
      authDatabaseUrl: 'postgres://owner@db/app',
      schema: 'public',
      redisUrl: null,
      host: '0.0.0.0',
      port: 8080,
      path: '/sinval/events',
      allowedOrigins: [],
      wakeup: 'poll',
      retentionMs: 3_600_000,
      readOnly: false,
      metrics: true,
      principal: {
        mode: 'forward',
        url: 'http://app/whoami',
        headers: ['cookie', 'authorization'],
        timeoutMs: 5000,
      },
      authorize: { mode: 'sql', function: 'public.sinval_allowed_scopes' },
    });
  });

  it('reads the file, and lets the environment win', () => {
    const c = resolveConfig(
      {
        databaseUrl: 'postgres://from-file',
        schema: 'app',
        port: 9000,
        allowedOrigins: ['https://a.test'],
        txidSpan: 500000,
        principal: { mode: 'jwt', jwksUrl: 'https://auth/jwks', tenantClaim: 'org' },
        authorize: { mode: 'webhook', url: 'https://app/authorize' },
      },
      {
        SINVAL_PORT: '9100',
        SINVAL_AUTHORIZE_SECRET: 'from-env',
        PORT: '1',
        SINVAL_READ_ONLY: 'true',
      },
    );
    expect(c.databaseUrl).toBe('postgres://from-file');
    expect(c.port).toBe(9100); // SINVAL_PORT beats PORT beats the file
    expect(c.txidSpan).toBe(500000n);
    expect(c.readOnly).toBe(true);
    expect(c.principal).toEqual({
      mode: 'jwt',
      jwksUrl: 'https://auth/jwks',
      tenantClaim: 'org',
      principalClaim: 'sub',
    });
    expect(c.authorize).toEqual({
      mode: 'webhook',
      url: 'https://app/authorize',
      secret: 'from-env',
      timeoutMs: 5000,
    });
  });

  it('takes PORT from platforms that set it', () => {
    expect(resolveConfig({}, { ...base, PORT: '10000' }).port).toBe(10000);
  });

  it.each([
    [{}, /SINVAL_DATABASE_URL/],
    [{ SINVAL_DATABASE_URL: 'x' }, /SINVAL_AUTH_MODE/],
    [{ ...base, SINVAL_AUTH_MODE: 'basic' }, /must be one of: jwt, forward/],
    [{ ...base, SINVAL_FORWARD_AUTH_URL: '' }, /SINVAL_FORWARD_AUTH_URL/],
    [{ ...base, SINVAL_SCHEMA: 'Bad-Schema' }, /Invalid schema name/],
    [{ ...base, SINVAL_AUTHORIZE_FUNCTION: 'x; DROP TABLE y' }, /function name/],
    [{ ...base, SINVAL_AUTHORIZE: 'webhook' }, /SINVAL_AUTHORIZE_URL/],
    [{ ...base, SINVAL_PORT: '-1' }, /non-negative integer/],
    [{ ...base, SINVAL_READ_ONLY: 'maybe' }, /true or false/],
    [{ ...base, SINVAL_TXID_SPAN: '0' }, /SINVAL_TXID_SPAN/],
    [{ ...base, SINVAL_WAKEUP: 'push' }, /poll, notify/],
  ])('rejects %j', (env, message) => {
    expect(() => resolveConfig({}, env)).toThrow(StandaloneConfigError);
    expect(() => resolveConfig({}, env)).toThrow(message);
  });
});
