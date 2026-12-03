// @sinvaljs/standalone (ADR-009): the service a non-Node backend runs. The hub gate (I-3, I-4,
// I-5) also runs through it, in hub.integration.test.ts; this file covers what is specific to
// the service: its auth modes, the webhook negative control, operations, and I-7 across two
// instances.
import { createServer, type IncomingMessage, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { SignJWT, exportJWK, generateKeyPair } from 'jose';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { encodeScopeKey } from '@sinvaljs/core';
import { ensureSinvalSchema } from '@sinvaljs/pg';
import {
  resolveConfig,
  startStandalone,
  type StandaloneOverrides,
  type StandaloneService,
} from '@sinvaljs/standalone';
import { SseTestClient } from './sse-client.js';
import { startTestPostgres, type TestPostgresHarness } from './test-db.js';
import { startTestRedis, type TestRedis } from './test-redis.js';

const ws = (workspaceId: string) => encodeScopeKey('workspace', { workspaceId });
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

const FAST: StandaloneOverrides = {
  logger: false,
  hub: { heartbeatMs: 200 },
  relay: { minPollMs: 5, maxPollMs: 20 },
};

async function listen(
  handler: (req: IncomingMessage, body: string) => [number, unknown] | Promise<[number, unknown]>,
) {
  const server: Server = createServer((req, res) => {
    let body = '';
    req.on('data', (c: Buffer) => (body += c.toString()));
    req.on('end', () => {
      void Promise.resolve(handler(req, body)).then(([status, json]) => {
        res.writeHead(status, { 'content-type': 'application/json' });
        res.end(json === undefined ? '' : JSON.stringify(json));
      });
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`,
    close: () =>
      new Promise<void>((resolve) => {
        server.closeAllConnections();
        server.close(() => {
          resolve();
        });
      }),
  };
}

describe('@sinvaljs/standalone', () => {
  let db: TestPostgresHarness;
  let redis: TestRedis;

  beforeAll(async () => {
    db = await startTestPostgres();
    redis = await startTestRedis();
  });

  afterAll(async () => {
    await redis.stop();
    await db.stop();
  });

  /** A schema with memberships and the SQL authorization function the service calls. */
  async function appSchema(): Promise<string> {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema });
    await db.pool.query(`
      CREATE TABLE "${schema}".memberships (
        tenant_id text, principal_id text, workspace_id text,
        PRIMARY KEY (tenant_id, principal_id, workspace_id));
      CREATE FUNCTION "${schema}".sinval_allowed_scopes(tenant text, principal text, requested text[])
      RETURNS text[] LANGUAGE sql STABLE AS $fn$
        SELECT coalesce(array_agg(k), '{}') FROM unnest(requested) AS k
        WHERE k IN (SELECT "${schema}".sinval_scope_key('workspace', jsonb_build_object('workspaceId', m.workspace_id))
                    FROM "${schema}".memberships m
                    WHERE m.tenant_id = tenant AND m.principal_id = principal)
      $fn$`);
    return schema;
  }

  const grant = (schema: string, principal: string, workspace: string) =>
    db.pool.query(`INSERT INTO "${schema}".memberships VALUES ('t', $1, $2)`, [
      principal,
      workspace,
    ]);
  const emit = (schema: string, workspace: string, entity: string) =>
    db.pool.query(
      `SELECT "${schema}".sinval_emit_hint('t', 'workspace', $1::jsonb, 'item.changed', $2)`,
      [JSON.stringify({ workspaceId: workspace }), entity],
    );
  /** Revoke in one transaction, as an application would: the membership and the control row. */
  const revoke = async (schema: string, principal: string, workspace: string) => {
    const client = await db.pool.connect();
    try {
      await client.query('BEGIN');
      await client.query(
        `DELETE FROM "${schema}".memberships WHERE principal_id = $1 AND workspace_id = $2`,
        [principal, workspace],
      );
      await client.query(`SELECT "${schema}".sinval_emit_revocation('t', $1, $2)`, [
        principal,
        ws(workspace),
      ]);
      await client.query('COMMIT');
    } finally {
      client.release();
    }
  };

  function env(schema: string, extra: Record<string, string>): Record<string, string> {
    return {
      SINVAL_DATABASE_URL: db.connectionString,
      SINVAL_SCHEMA: schema,
      SINVAL_HOST: '127.0.0.1',
      SINVAL_PORT: '0',
      ...extra,
    };
  }

  /** Forward auth that trusts an `x-user` header: who the request is, as the app would answer. */
  const forward = async () =>
    listen((req) =>
      typeof req.headers['x-user'] === 'string'
        ? [200, { tenantId: 't', principalId: req.headers['x-user'] }]
        : [401, undefined],
    );

  const eventsUrl = (svc: StandaloneService, scopes: readonly string[]) =>
    `${svc.url}/sinval/events?${scopes.map((s) => `scope=${encodeURIComponent(s)}`).join('&')}`;

  describe('principal from a JWT', () => {
    it('accepts a valid token from the header or cookie, and refuses anything else with 401', async () => {
      const schema = await appSchema();
      await grant(schema, 'alice', 'ws-1');
      const { publicKey, privateKey } = await generateKeyPair('ES256');
      const jwk = { ...(await exportJWK(publicKey)), kid: 'k1', alg: 'ES256', use: 'sig' };
      const jwks = await listen(() => [200, { keys: [jwk] }]);
      const sign = (claims: Record<string, unknown>, opts: { exp?: string; iss?: string } = {}) =>
        new SignJWT(claims)
          .setProtectedHeader({ alg: 'ES256', kid: 'k1' })
          .setIssuer(opts.iss ?? 'https://auth.test')
          .setIssuedAt()
          .setExpirationTime(opts.exp ?? '5m')
          .sign(privateKey);

      const svc = await startStandalone(
        resolveConfig(
          {},
          env(schema, {
            SINVAL_AUTH_MODE: 'jwt',
            SINVAL_JWKS_URL: `${jwks.url}/.well-known/jwks.json`,
            SINVAL_JWT_ISSUER: 'https://auth.test',
            SINVAL_JWT_TENANT_CLAIM: 'org',
            SINVAL_JWT_COOKIE: 'session',
          }),
        ),
        FAST,
      );
      try {
        const url = eventsUrl(svc, [ws('ws-1')]);
        const good = await sign({ sub: 'alice', org: 't' });
        const viaHeader = await SseTestClient.open(url, {
          headers: { authorization: `Bearer ${good}` },
        });
        expect(viaHeader.status).toBe(200);
        await emit(schema, 'ws-1', 'h1');
        await viaHeader.waitFor(() => viaHeader.hintIds.includes('h1'), 5000, 'hint');
        await viaHeader.disconnect();

        const viaCookie = await SseTestClient.open(url, {
          headers: { cookie: `other=1; session=${good}` },
        });
        expect(viaCookie.status).toBe(200);
        await viaCookie.disconnect();

        const refused = [
          {},
          { authorization: 'Bearer not-a-jwt' },
          { authorization: `Bearer ${await sign({ sub: 'alice', org: 't' }, { exp: '-1m' })}` },
          {
            authorization: `Bearer ${await sign({ sub: 'alice', org: 't' }, { iss: 'https://evil.test' })}`,
          },
          { authorization: `Bearer ${await sign({ sub: 'alice' })}` }, // no tenant claim
        ];
        for (const headers of refused) {
          const c = await SseTestClient.open(url, { headers });
          expect(c.status, JSON.stringify(headers).slice(0, 40)).toBe(401);
        }
        // Authenticated, but not a member of ws-2.
        const forbidden = await SseTestClient.open(eventsUrl(svc, [ws('ws-2')]), {
          headers: { authorization: `Bearer ${good}` },
        });
        expect(forbidden.status).toBe(403);
      } finally {
        await svc.stop();
        await jwks.close();
      }
    });
  });

  describe('scope authorization by webhook', () => {
    /**
     * After a revocation, reconnecting must be refused. That holds when the authorizer reads
     * committed state on every call (SQL, or an honest webhook). A webhook that answers from a
     * cache approves the revoked scope again: the negative control (ADR-009), which must fail.
     */
    async function reconnectAfterRevocation(mode: 'sql' | 'honest-webhook' | 'caching-webhook') {
      const schema = await appSchema();
      await grant(schema, 'alice', 'ws-1');
      const cache = new Map<string, string[]>();
      const whoami = await listen((req) =>
        typeof req.headers['x-user'] === 'string'
          ? [200, { tenantId: 't', principalId: req.headers['x-user'] }]
          : [401, undefined],
      );
      let calls = 0;
      let badSecret = false;
      const authorizer = await listen(async (req, body) => {
        calls++;
        if (req.headers.authorization !== 'Bearer shh') badSecret = true;
        const { principal, requested } = JSON.parse(body) as {
          principal: { tenantId: string; principalId: string };
          requested: string[];
        };
        const key = `${principal.principalId}|${requested.join(',')}`;
        const cached = mode === 'caching-webhook' ? cache.get(key) : undefined;
        if (cached !== undefined) return [200, { allowed: cached }];
        const res = await db.pool.query<{ allowed: string[] }>(
          `SELECT "${schema}".sinval_allowed_scopes($1, $2, $3::text[]) AS allowed`,
          [principal.tenantId, principal.principalId, requested],
        );
        cache.set(key, res.rows[0]!.allowed);
        return [200, { allowed: res.rows[0]!.allowed }];
      });

      const authorize =
        mode === 'sql'
          ? {}
          : {
              SINVAL_AUTHORIZE: 'webhook',
              SINVAL_AUTHORIZE_URL: authorizer.url,
              SINVAL_AUTHORIZE_SECRET: 'shh',
            };
      const svc = await startStandalone(
        resolveConfig(
          {},
          env(schema, {
            SINVAL_AUTH_MODE: 'forward',
            SINVAL_FORWARD_AUTH_URL: whoami.url,
            SINVAL_FORWARD_AUTH_HEADERS: 'x-user',
            ...authorize,
          }),
        ),
        FAST,
      );
      try {
        const open = () =>
          SseTestClient.open(eventsUrl(svc, [ws('ws-1')]), { headers: { 'x-user': 'alice' } });
        const first = await open();
        expect(first.status).toBe(200);
        await first.waitFor(() => first.lastEventId !== null, 5000, 'cursor');
        await revoke(schema, 'alice', 'ws-1');
        await first.waitFor(() => !first.isOpen, 5000, 'revocation to close the stream');
        expect(first.framesOf('revoked')).toHaveLength(1);

        const second = await open();
        let leaked = false;
        if (second.status === 200) {
          await emit(schema, 'ws-1', 'after-revoke');
          await second.waitFor(() => second.hintIds.includes('after-revoke'), 5000, 'leak');
          leaked = true;
          await second.disconnect();
        }
        if (mode !== 'sql') {
          expect(calls).toBe(2);
          expect(badSecret).toBe(false);
        }
        return { status: second.status, leaked };
      } finally {
        await svc.stop();
        await whoami.close();
        await authorizer.close();
      }
    }

    it('SQL (default): a revoked principal reconnecting is refused', async () => {
      expect(await reconnectAfterRevocation('sql')).toEqual({ status: 403, leaked: false });
    });

    it('webhook that reads committed state: a revoked principal reconnecting is refused', async () => {
      expect(await reconnectAfterRevocation('honest-webhook')).toEqual({
        status: 403,
        leaked: false,
      });
    });

    it('negative control: a caching webhook lets the revoked principal back in, and hints leak', async () => {
      expect(await reconnectAfterRevocation('caching-webhook')).toEqual({
        status: 200,
        leaked: true,
      });
    });
  });

  describe('operations', () => {
    it('serves health, Prometheus metrics, and CORS for configured origins only', async () => {
      const schema = await appSchema();
      await grant(schema, 'alice', 'ws-1');
      const whoami = await forward();
      const svc = await startStandalone(
        resolveConfig(
          {},
          env(schema, {
            SINVAL_AUTH_MODE: 'forward',
            SINVAL_FORWARD_AUTH_URL: whoami.url,
            SINVAL_FORWARD_AUTH_HEADERS: 'x-user',
            SINVAL_ALLOWED_ORIGINS: 'https://app.test',
          }),
        ),
        FAST,
      );
      try {
        const health = await fetch(`${svc.url}/health`);
        expect(health.status).toBe(200);
        expect(await health.json()).toMatchObject({ ok: true, readOnly: false, connections: 0 });

        const client = await SseTestClient.open(eventsUrl(svc, [ws('ws-1')]), {
          headers: { 'x-user': 'alice' },
        });
        for (let i = 0; i < 3; i++) await emit(schema, 'ws-1', `m${i}`);
        await client.waitFor(() => client.hintIds.length === 3, 5000, 'hints');
        const metrics = await (await fetch(`${svc.url}/metrics`)).text();
        expect(metrics).toContain('# TYPE sinval_connections gauge');
        expect(metrics).toMatch(/^sinval_connections 1$/m);
        expect(metrics).toMatch(/^sinval_connections_opened_total\{resumed="false"\} 1$/m);
        expect(metrics).toMatch(/^sinval_relay_leader 1$/m);
        expect(metrics).toMatch(/^sinval_relay_lag_txids \d+$/m);
        const hints = /^sinval_hints_total (\d+)$/m.exec(metrics);
        expect(Number(hints?.[1])).toBeGreaterThanOrEqual(3);
        await client.disconnect();

        const allowed = await fetch(`${svc.url}/sinval/events`, {
          method: 'OPTIONS',
          headers: { origin: 'https://app.test', 'access-control-request-method': 'GET' },
        });
        expect(allowed.status).toBe(204);
        expect(allowed.headers.get('access-control-allow-origin')).toBe('https://app.test');
        expect(allowed.headers.get('access-control-allow-credentials')).toBe('true');
        const denied = await fetch(`${svc.url}/sinval/events`, {
          method: 'OPTIONS',
          headers: { origin: 'https://evil.test', 'access-control-request-method': 'GET' },
        });
        expect(denied.status).toBe(403);
      } finally {
        await svc.stop();
        await whoami.close();
      }
    });

    it('shuts down promptly with streams open: they end first, then the server closes', async () => {
      const schema = await appSchema();
      await grant(schema, 'alice', 'ws-1');
      const whoami = await forward();
      const svc = await startStandalone(
        resolveConfig(
          {},
          env(schema, {
            SINVAL_AUTH_MODE: 'forward',
            SINVAL_FORWARD_AUTH_URL: whoami.url,
            SINVAL_FORWARD_AUTH_HEADERS: 'x-user',
          }),
        ),
        FAST,
      );
      try {
        const clients = await Promise.all(
          [1, 2, 3].map(() =>
            SseTestClient.open(eventsUrl(svc, [ws('ws-1')]), { headers: { 'x-user': 'alice' } }),
          ),
        );
        const t0 = performance.now();
        await svc.stop();
        expect(performance.now() - t0).toBeLessThan(2000);
        for (const c of clients) await c.waitFor(() => !c.isOpen, 2000, 'stream end');
      } finally {
        await whoami.close();
      }
    });

    it('read-only mode never changes the schema', async () => {
      const empty = await db.createIsolatedSchema();
      const whoami = await forward();
      const config = resolveConfig(
        {},
        env(empty, {
          SINVAL_AUTH_MODE: 'forward',
          SINVAL_FORWARD_AUTH_URL: whoami.url,
          SINVAL_READ_ONLY: 'true',
        }),
      );
      try {
        await expect(startStandalone(config, FAST)).rejects.toThrow(/has no sinval outbox/);
        const tables = await db.pool.query(
          `SELECT 1 FROM pg_tables WHERE schemaname = $1 AND tablename LIKE 'sinval%'`,
          [empty],
        );
        expect(tables.rows).toEqual([]);

        // On an installed schema it serves, without partition maintenance.
        const schema = await appSchema();
        const before = await db.pool.query(
          `SELECT count(*)::int AS n FROM pg_inherits WHERE inhparent = '"${schema}".sinval_outbox'::regclass`,
        );
        const svc = await startStandalone({ ...config, schema }, FAST);
        try {
          const health = await fetch(`${svc.url}/health`);
          expect(await health.json()).toMatchObject({ ok: true, readOnly: true });
          await sleep(100);
          const after = await db.pool.query(
            `SELECT count(*)::int AS n FROM pg_inherits WHERE inhparent = '"${schema}".sinval_outbox'::regclass`,
          );
          expect(after.rows).toEqual(before.rows);
        } finally {
          await svc.stop();
        }
      } finally {
        await whoami.close();
      }
    });
  });

  describe('I-7: two instances fanned out through Redis/Valkey', () => {
    it('clients on both instances get every hint exactly once, and survive the leader stopping mid-storm', async () => {
      const schema = await appSchema();
      for (const p of ['p0', 'p1', 'p2', 'p3']) await grant(schema, p, 'ws-1');
      const whoami = await forward();
      const base = env(schema, {
        SINVAL_AUTH_MODE: 'forward',
        SINVAL_FORWARD_AUTH_URL: whoami.url,
        SINVAL_FORWARD_AUTH_HEADERS: 'x-user',
        SINVAL_REDIS_URL: `redis://${redis.host}:${redis.port}`,
        SINVAL_REDIS_STREAM_KEY: `sinval:${schema}`,
      });
      const a = await startStandalone(resolveConfig({}, base), FAST);
      const b = await startStandalone(resolveConfig({}, base), FAST);
      try {
        await sleep(100);
        const [leader, follower] = a.relay.isLeader ? [a, b] : [b, a];
        expect(leader.relay.isLeader).toBe(true);
        expect(follower.relay.isLeader).toBe(false);
        const open = (svc: StandaloneService, user: string) =>
          SseTestClient.open(eventsUrl(svc, [ws('ws-1')]), { headers: { 'x-user': user } });
        const onLeader = [await open(leader, 'p0'), await open(leader, 'p1')];
        const onFollower = [await open(follower, 'p2'), await open(follower, 'p3')];
        for (const c of [...onLeader, ...onFollower]) {
          await c.waitFor(() => c.lastEventId !== null, 5000, 'cursor');
        }

        // Every pod delivers every hint, exactly once, without faults.
        const first = Array.from({ length: 40 }, (_, i) => `a-${i}`);
        for (const id of first) await emit(schema, 'ws-1', id);
        for (const c of [...onLeader, ...onFollower]) {
          await c.waitFor(() => first.every((id) => c.hintIds.includes(id)), 10_000, 'storm 1');
          expect(c.hintIds.filter((id) => id.startsWith('a-'))).toEqual(first);
        }

        // The leader stops mid-storm; the follower takes over the relay and loses nothing.
        const second = Array.from({ length: 60 }, (_, i) => `b-${i}`);
        const writing = (async () => {
          for (const id of second) {
            await emit(schema, 'ws-1', id);
            await sleep(2);
          }
        })();
        await sleep(30);
        await leader.stop();
        await writing;
        for (const c of onFollower) {
          await c.waitFor(() => second.every((id) => c.hintIds.includes(id)), 15_000, 'storm 2');
          expect(c.framesOf('resync_required')).toEqual([]);
        }
        expect(follower.relay.isLeader).toBe(true);
        // The fault happened: the leader's clients were cut off by its shutdown.
        for (const c of onLeader) expect(c.isOpen).toBe(false);
        for (const c of onFollower) await c.disconnect();
      } finally {
        await a.stop().catch(() => undefined);
        await b.stop().catch(() => undefined);
        await whoami.close();
      }
    });
  });
});
