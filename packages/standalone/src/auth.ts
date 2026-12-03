import type { SinvalAuthorizeScopes, SinvalPrincipal } from '@sinvaljs/server';
import { createRemoteJWKSet, jwtVerify } from 'jose';
import type { Pool } from 'pg';
import type { AuthorizeConfig, PrincipalConfig } from './config.js';

/** The parts of an incoming request that principal resolution reads. */
export interface IncomingAuth {
  readonly headers: Readonly<Record<string, string | string[] | undefined>>;
}

export type ResolvePrincipal = (request: IncomingAuth) => Promise<SinvalPrincipal | null>;

function header(request: IncomingAuth, name: string): string | undefined {
  const value = request.headers[name];
  return Array.isArray(value) ? value.join(', ') : value;
}

function cookieValue(cookieHeader: string | undefined, name: string): string | undefined {
  if (cookieHeader === undefined) return undefined;
  for (const part of cookieHeader.split(';')) {
    const eq = part.indexOf('=');
    if (eq > 0 && part.slice(0, eq).trim() === name) {
      return decodeURIComponent(part.slice(eq + 1).trim());
    }
  }
  return undefined;
}

function principalOf(tenantId: unknown, principalId: unknown): SinvalPrincipal | null {
  return typeof tenantId === 'string' &&
    tenantId.length > 0 &&
    typeof principalId === 'string' &&
    principalId.length > 0
    ? { tenantId, principalId }
    : null;
}

export function createPrincipalResolver(config: PrincipalConfig): ResolvePrincipal {
  if (config.mode === 'jwt') {
    const jwks = createRemoteJWKSet(new URL(config.jwksUrl));
    return async (request) => {
      const auth = header(request, 'authorization');
      const token =
        auth !== undefined && /^bearer /i.test(auth)
          ? auth.slice(7).trim()
          : config.cookie !== undefined
            ? cookieValue(header(request, 'cookie'), config.cookie)
            : undefined;
      if (token === undefined || token === '') return null;
      try {
        const { payload } = await jwtVerify(token, jwks, {
          ...(config.issuer !== undefined ? { issuer: config.issuer } : {}),
          ...(config.audience !== undefined ? { audience: config.audience } : {}),
        });
        return principalOf(payload[config.tenantClaim], payload[config.principalClaim]);
      } catch {
        return null; // bad signature, expired, wrong issuer or audience: 401
      }
    };
  }

  return async (request) => {
    const forwarded: Record<string, string> = {};
    for (const name of config.headers) {
      const value = header(request, name);
      if (value !== undefined) forwarded[name] = value;
    }
    const res = await fetch(config.url, {
      headers: forwarded,
      signal: AbortSignal.timeout(config.timeoutMs),
    });
    if (res.status === 401 || res.status === 403) return null;
    if (!res.ok) {
      throw new Error(`Forward auth answered ${res.status}.`);
    }
    const body = (await res.json()) as { tenantId?: unknown; principalId?: unknown };
    const principal = principalOf(body.tenantId, body.principalId);
    if (principal === null) {
      throw new Error('Forward auth must answer { "tenantId": string, "principalId": string }.');
    }
    return principal;
  };
}

function quoteFunction(name: string): string {
  return name
    .split('.')
    .map((part) => `"${part}"`)
    .join('.');
}

/**
 * The hub's `authorizeScopes`. The SQL mode reads committed state in the same database as the
 * outbox by construction, which is what ADR-004's "authorize after registering" needs; a webhook
 * must do the same on every call (no caches).
 */
export function createScopeAuthorizer(
  config: AuthorizeConfig,
  authPool: Pool,
): SinvalAuthorizeScopes {
  if (config.mode === 'sql') {
    const sql = `SELECT ${quoteFunction(config.function)}($1::text, $2::text, $3::text[]) AS allowed`;
    return async (principal, requested) => {
      const res = await authPool.query<{ allowed: string[] | null }>(sql, [
        principal.tenantId,
        principal.principalId,
        requested,
      ]);
      const allowed = new Set(res.rows[0]?.allowed ?? []);
      return requested.filter((k) => allowed.has(k));
    };
  }

  return async (principal, requested) => {
    const res = await fetch(config.url, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        ...(config.secret !== undefined ? { authorization: `Bearer ${config.secret}` } : {}),
      },
      body: JSON.stringify({ principal, requested }),
      signal: AbortSignal.timeout(config.timeoutMs),
    });
    if (!res.ok) {
      throw new Error(`Authorization webhook answered ${res.status}.`);
    }
    const body = (await res.json()) as { allowed?: unknown };
    if (!Array.isArray(body.allowed)) {
      throw new Error('Authorization webhook must answer { "allowed": string[] }.');
    }
    const allowed = new Set(body.allowed.filter((k): k is string => typeof k === 'string'));
    return requested.filter((k) => allowed.has(k));
  };
}
