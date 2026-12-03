import { readFileSync } from 'node:fs';

/** Who a connection is: verified from a JWT, or asked of the application (forward auth). */
export type PrincipalConfig =
  | {
      readonly mode: 'jwt';
      /** JSON Web Key Set used to verify bearer tokens. */
      readonly jwksUrl: string;
      readonly issuer?: string;
      readonly audience?: string;
      /** Claim holding the tenant ID. Default `tenant_id`. */
      readonly tenantClaim: string;
      /** Claim holding the principal ID. Default `sub`. */
      readonly principalClaim: string;
      /** Also accept the token from this cookie (for same-site deployments). */
      readonly cookie?: string;
    }
  | {
      readonly mode: 'forward';
      /**
       * Application endpoint called with the request's `headers`; it answers 200 with
       * `{ "tenantId": "...", "principalId": "..." }`, or 401/403.
       */
      readonly url: string;
      /** Request headers forwarded to `url`. Default `cookie` and `authorization`. */
      readonly headers: readonly string[];
      readonly timeoutMs: number;
    };

/** Which scopes a principal may subscribe to. Both must read committed state (ADR-004, ADR-009). */
export type AuthorizeConfig =
  | {
      readonly mode: 'sql';
      /**
       * A function `(tenant_id text, principal_id text, requested text[]) RETURNS text[]`, called
       * on the authorization database. Default `sinval_allowed_scopes` in the sinval schema.
       */
      readonly function: string;
    }
  | {
      readonly mode: 'webhook';
      /** POSTed `{ principal, requested }`; answers `{ "allowed": [...] }`. */
      readonly url: string;
      /** Sent as `Authorization: Bearer <secret>`. */
      readonly secret?: string;
      readonly timeoutMs: number;
    };

export interface StandaloneConfig {
  /** Owner role: relay, replays, partition maintenance. */
  readonly databaseUrl: string;
  /** Role for authorization queries. Default: `databaseUrl`. */
  readonly authDatabaseUrl: string;
  readonly schema: string;
  /** Redis or Valkey, for fan-out across instances. Without it, one instance serves everyone. */
  readonly redisUrl: string | null;
  /** Stream key, when several deployments share one Redis. Default `sinval:ticks`. */
  readonly redisStreamKey?: string;
  readonly host: string;
  readonly port: number;
  /** SSE route. Default `/sinval/events`. */
  readonly path: string;
  /** Origins allowed to connect from a browser (CORS, with credentials). */
  readonly allowedOrigins: readonly string[];
  readonly wakeup: 'poll' | 'notify';
  readonly notifyChannel?: string;
  /** How long hints stay replayable for reconnecting clients. Default one hour. */
  readonly retentionMs: number;
  readonly txidSpan?: bigint;
  /**
   * Never change the database schema: no `ensureSinvalSchema` at startup, no partition
   * maintenance. For a role without DDL rights; something else (another instance, or
   * `sinval schema ensure` on a schedule) must keep the partitions topped up.
   */
  readonly readOnly: boolean;
  readonly principal: PrincipalConfig;
  readonly authorize: AuthorizeConfig;
  /** Serve Prometheus metrics at `/metrics`. Default true. */
  readonly metrics: boolean;
  readonly heartbeatMs?: number;
  readonly maxScopesPerConnection?: number;
  /** Give up on a graceful shutdown after this long. Default 10 seconds. */
  readonly shutdownTimeoutMs: number;
  readonly logLevel: string;
}

export class StandaloneConfigError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'StandaloneConfigError';
  }
}

type Json = Record<string, unknown>;

function str(value: unknown, name: string): string | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  if (typeof value !== 'string') throw new StandaloneConfigError(`${name} must be a string.`);
  return value;
}

function int(value: unknown, name: string): number | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  const n = typeof value === 'number' ? value : Number(value);
  if (!Number.isInteger(n) || n < 0) {
    throw new StandaloneConfigError(`${name} must be a non-negative integer.`);
  }
  return n;
}

function bool(value: unknown, name: string): boolean | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  if (typeof value === 'boolean') return value;
  if (value === 'true' || value === '1') return true;
  if (value === 'false' || value === '0') return false;
  throw new StandaloneConfigError(`${name} must be true or false.`);
}

function list(value: unknown, name: string): string[] | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  if (typeof value === 'string') {
    return value
      .split(',')
      .map((s) => s.trim())
      .filter((s) => s.length > 0);
  }
  if (Array.isArray(value) && value.every((v) => typeof v === 'string')) return value;
  throw new StandaloneConfigError(`${name} must be a list of strings.`);
}

function required<T>(value: T | undefined, name: string): T {
  if (value === undefined) throw new StandaloneConfigError(`${name} is required.`);
  return value;
}

function oneOf<T extends string>(value: string | undefined, name: string, options: readonly T[]) {
  if (value === undefined) return undefined;
  if (!(options as readonly string[]).includes(value)) {
    throw new StandaloneConfigError(`${name} must be one of: ${options.join(', ')}.`);
  }
  return value as T;
}

/**
 * Build the configuration from an optional JSON file's contents and the environment.
 * Environment variables win over the file, so secrets can stay out of it.
 */
export function resolveConfig(
  file: Json = {},
  env: Readonly<Record<string, string | undefined>> = process.env,
): StandaloneConfig {
  const fp = (file.principal ?? {}) as Json;
  const fa = (file.authorize ?? {}) as Json;

  const databaseUrl = required(
    str(env.SINVAL_DATABASE_URL ?? env.DATABASE_URL ?? file.databaseUrl, 'SINVAL_DATABASE_URL'),
    'SINVAL_DATABASE_URL (or databaseUrl)',
  );
  const schema = str(env.SINVAL_SCHEMA ?? file.schema, 'SINVAL_SCHEMA') ?? 'public';
  if (!/^[a-z_][a-z0-9_]{0,62}$/.test(schema)) {
    throw new StandaloneConfigError(`Invalid schema name: "${schema}".`);
  }

  const principalMode =
    oneOf(str(env.SINVAL_AUTH_MODE ?? fp.mode, 'SINVAL_AUTH_MODE'), 'SINVAL_AUTH_MODE', [
      'jwt',
      'forward',
    ] as const) ??
    (() => {
      throw new StandaloneConfigError('SINVAL_AUTH_MODE (principal.mode) must be jwt or forward.');
    })();
  let principal: PrincipalConfig;
  if (principalMode === 'jwt') {
    const issuer = str(env.SINVAL_JWT_ISSUER ?? fp.issuer, 'SINVAL_JWT_ISSUER');
    const audience = str(env.SINVAL_JWT_AUDIENCE ?? fp.audience, 'SINVAL_JWT_AUDIENCE');
    const cookie = str(env.SINVAL_JWT_COOKIE ?? fp.cookie, 'SINVAL_JWT_COOKIE');
    principal = {
      mode: 'jwt',
      jwksUrl: required(
        str(env.SINVAL_JWKS_URL ?? fp.jwksUrl, 'SINVAL_JWKS_URL'),
        'SINVAL_JWKS_URL (principal.jwksUrl)',
      ),
      tenantClaim:
        str(env.SINVAL_JWT_TENANT_CLAIM ?? fp.tenantClaim, 'SINVAL_JWT_TENANT_CLAIM') ??
        'tenant_id',
      principalClaim:
        str(env.SINVAL_JWT_PRINCIPAL_CLAIM ?? fp.principalClaim, 'SINVAL_JWT_PRINCIPAL_CLAIM') ??
        'sub',
      ...(issuer !== undefined ? { issuer } : {}),
      ...(audience !== undefined ? { audience } : {}),
      ...(cookie !== undefined ? { cookie } : {}),
    };
  } else {
    principal = {
      mode: 'forward',
      url: required(
        str(env.SINVAL_FORWARD_AUTH_URL ?? fp.url, 'SINVAL_FORWARD_AUTH_URL'),
        'SINVAL_FORWARD_AUTH_URL (principal.url)',
      ),
      headers: (
        list(env.SINVAL_FORWARD_AUTH_HEADERS ?? fp.headers, 'SINVAL_FORWARD_AUTH_HEADERS') ?? [
          'cookie',
          'authorization',
        ]
      ).map((h) => h.toLowerCase()),
      timeoutMs: int(env.SINVAL_FORWARD_AUTH_TIMEOUT_MS ?? fp.timeoutMs, 'timeoutMs') ?? 5000,
    };
  }

  const authorizeMode =
    oneOf(str(env.SINVAL_AUTHORIZE ?? fa.mode, 'SINVAL_AUTHORIZE'), 'SINVAL_AUTHORIZE', [
      'sql',
      'webhook',
    ] as const) ?? 'sql';
  let authorize: AuthorizeConfig;
  if (authorizeMode === 'sql') {
    const fn =
      str(env.SINVAL_AUTHORIZE_FUNCTION ?? fa.function, 'SINVAL_AUTHORIZE_FUNCTION') ??
      `${schema}.sinval_allowed_scopes`;
    if (!/^([a-z_][a-z0-9_]{0,62}\.)?[a-z_][a-z0-9_]{0,62}$/.test(fn)) {
      throw new StandaloneConfigError(
        `SINVAL_AUTHORIZE_FUNCTION must be a function name like app.sinval_allowed_scopes, not "${fn}".`,
      );
    }
    authorize = { mode: 'sql', function: fn };
  } else {
    const secret = str(env.SINVAL_AUTHORIZE_SECRET ?? fa.secret, 'SINVAL_AUTHORIZE_SECRET');
    authorize = {
      mode: 'webhook',
      url: required(
        str(env.SINVAL_AUTHORIZE_URL ?? fa.url, 'SINVAL_AUTHORIZE_URL'),
        'SINVAL_AUTHORIZE_URL (authorize.url)',
      ),
      timeoutMs: int(env.SINVAL_AUTHORIZE_TIMEOUT_MS ?? fa.timeoutMs, 'timeoutMs') ?? 5000,
      ...(secret !== undefined ? { secret } : {}),
    };
  }

  const txidSpan = str(
    env.SINVAL_TXID_SPAN ??
      (typeof file.txidSpan === 'number' ? String(file.txidSpan) : file.txidSpan),
    'SINVAL_TXID_SPAN',
  );
  const notifyChannel = str(env.SINVAL_NOTIFY_CHANNEL ?? file.notifyChannel, 'notifyChannel');
  const redisStreamKey = str(
    env.SINVAL_REDIS_STREAM_KEY ?? file.redisStreamKey,
    'SINVAL_REDIS_STREAM_KEY',
  );
  const heartbeatMs = int(env.SINVAL_HEARTBEAT_MS ?? file.heartbeatMs, 'heartbeatMs');
  const maxScopes = int(
    env.SINVAL_MAX_SCOPES_PER_CONNECTION ?? file.maxScopesPerConnection,
    'maxScopesPerConnection',
  );
  if (txidSpan !== undefined && !/^[1-9][0-9]*$/.test(txidSpan)) {
    throw new StandaloneConfigError('SINVAL_TXID_SPAN must be a positive integer.');
  }

  return {
    databaseUrl,
    authDatabaseUrl:
      str(env.SINVAL_AUTH_DATABASE_URL ?? file.authDatabaseUrl, 'SINVAL_AUTH_DATABASE_URL') ??
      databaseUrl,
    schema,
    redisUrl: str(env.SINVAL_REDIS_URL ?? file.redisUrl, 'SINVAL_REDIS_URL') ?? null,
    host: str(env.SINVAL_HOST ?? file.host, 'SINVAL_HOST') ?? '0.0.0.0',
    port: int(env.SINVAL_PORT ?? env.PORT ?? file.port, 'SINVAL_PORT') ?? 8080,
    path: str(env.SINVAL_PATH ?? file.path, 'SINVAL_PATH') ?? '/sinval/events',
    allowedOrigins:
      list(env.SINVAL_ALLOWED_ORIGINS ?? file.allowedOrigins, 'SINVAL_ALLOWED_ORIGINS') ?? [],
    wakeup:
      oneOf(str(env.SINVAL_WAKEUP ?? file.wakeup, 'SINVAL_WAKEUP'), 'SINVAL_WAKEUP', [
        'poll',
        'notify',
      ] as const) ?? 'poll',
    retentionMs:
      int(env.SINVAL_RETENTION_MS ?? file.retentionMs, 'SINVAL_RETENTION_MS') ?? 3_600_000,
    readOnly: bool(env.SINVAL_READ_ONLY ?? file.readOnly, 'SINVAL_READ_ONLY') ?? false,
    principal,
    authorize,
    metrics: bool(env.SINVAL_METRICS ?? file.metrics, 'SINVAL_METRICS') ?? true,
    shutdownTimeoutMs:
      int(env.SINVAL_SHUTDOWN_TIMEOUT_MS ?? file.shutdownTimeoutMs, 'shutdownTimeoutMs') ?? 10_000,
    logLevel: str(env.SINVAL_LOG_LEVEL ?? file.logLevel, 'SINVAL_LOG_LEVEL') ?? 'info',
    ...(txidSpan !== undefined ? { txidSpan: BigInt(txidSpan) } : {}),
    ...(notifyChannel !== undefined ? { notifyChannel } : {}),
    ...(redisStreamKey !== undefined ? { redisStreamKey } : {}),
    ...(heartbeatMs !== undefined ? { heartbeatMs } : {}),
    ...(maxScopes !== undefined ? { maxScopesPerConnection: maxScopes } : {}),
  };
}

/** `resolveConfig` with the JSON file at `path` (if given) and `process.env`. */
export function loadConfig(path?: string): StandaloneConfig {
  let file: Json = {};
  if (path !== undefined) {
    try {
      file = JSON.parse(readFileSync(path, 'utf8')) as Json;
    } catch (err) {
      throw new StandaloneConfigError(
        `Could not read ${path}: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
  }
  return resolveConfig(file);
}
