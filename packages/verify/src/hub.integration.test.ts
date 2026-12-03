import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { getRequestListener } from '@hono/node-server';
import { resolveConfig, startStandalone } from '@sinvaljs/standalone';
import Fastify from 'fastify';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { z } from 'zod';
import { SINVAL_ALL_SCOPES, defineSinvalContract, encodeScopeKey } from '@sinvaljs/core';
import { sinvalFastify } from '@sinvaljs/fastify';
import {
  SinvalPgRelay,
  emitHint,
  emitRevocation,
  ensurePartitionHeadroom,
  ensureSinvalSchema,
  pruneExpiredPartitions,
  withTenantTransaction,
  type QueryExecutor,
} from '@sinvaljs/pg';
import {
  SinvalHub,
  createSinvalHandler,
  type SinvalCloseReason,
  type SinvalHubEvent,
  type SinvalSink,
} from '@sinvaljs/server';
import { seededRandom } from './reference-subscriber.js';
import { SseTestClient } from './sse-client.js';
import { startTestPostgres, type TestPostgresHarness } from './test-db.js';

const contract = defineSinvalContract({
  scopes: { workspace: z.object({ workspaceId: z.string().min(1) }) },
  events: { 'item.changed': { scope: 'workspace', hasEntityId: true } },
});

const ws = (workspaceId: string) => encodeScopeKey('workspace', { workspaceId });
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/**
 * The gate runs once per HTTP adapter: `@sinvaljs/fastify`, `createSinvalHandler` (the Web
 * `Request`/`Response` handler) served by `@hono/node-server`, the usual way to run a fetch
 * handler on Node, and `@sinvaljs/standalone` (ADR-009). The standalone run is black-box on the
 * application side, as a Python or Go backend would use it: hints and revocations come from the
 * SQL functions, principals from forward auth, and scopes from a SQL authorization function.
 */
const ADAPTERS = ['fastify', 'web', 'standalone'] as const;
type Adapter = (typeof ADAPTERS)[number];

interface Stack {
  readonly adapter: Adapter;
  readonly schema: string;
  readonly relay: SinvalPgRelay;
  readonly hub: SinvalHub;
  /** The Web handler itself (web adapter only), for driving a response in process. */
  readonly handler: ((request: Request) => Promise<Response>) | null;
  readonly baseUrl: string;
  readonly events: SinvalHubEvent[];
  /**
   * Holds pending authorizations until it resolves (after they read memberships); tests use it
   * to open race windows.
   */
  authorizeGate: Promise<void> | null;
  url(scopes: readonly string[]): string;
  open(
    tenantId: string,
    principalId: string,
    scopes: readonly string[],
    lastEventId?: string | null,
  ): Promise<SseTestClient>;
  emit(tenantId: string, workspaceId: string, entityId: string, tx?: QueryExecutor): Promise<void>;
  grant(tenantId: string, principalId: string, workspaceId: string): Promise<void>;
  stop(): Promise<void>;
}

describe('Milestone 2 gate: SSE hub over real PostgreSQL, through each HTTP adapter', () => {
  let db: TestPostgresHarness;
  let dbStarted = false;

  beforeAll(async () => {
    db = await startTestPostgres();
    dbStarted = true;
  });

  afterAll(async () => {
    if (dbStarted) {
      await db.stop();
    }
  });

  async function startStackFor(
    adapter: Adapter,
    options: {
      autoRelay?: boolean;
      txidSpan?: bigint;
      hub?: Partial<ConstructorParameters<typeof SinvalHub>[0]>;
    } = {},
  ): Promise<Stack> {
    const schema = await db.createIsolatedSchema();
    const txidSpan = options.txidSpan ?? 100_000n;
    await ensureSinvalSchema(db.pool, { schema, txidSpan });
    await db.pool.query(
      `CREATE TABLE "${schema}".memberships (
         tenant_id text NOT NULL, principal_id text NOT NULL, workspace_id text NOT NULL,
         PRIMARY KEY (tenant_id, principal_id, workspace_id))`,
    );

    const events: SinvalHubEvent[] = [];
    if (adapter === 'standalone') {
      return startStandaloneStack(schema, txidSpan, events, options);
    }

    const hub = new SinvalHub({
      executor: db.pool,
      schema,
      heartbeatMs: 200,
      replayPageSize: 7,
      onEvent: (e) => events.push(e),
      authorizeScopes: async (principal, requested) => {
        const res = await db.pool.query<{ workspace_id: string }>(
          `SELECT workspace_id FROM "${schema}".memberships WHERE tenant_id = $1 AND principal_id = $2`,
          [principal.tenantId, principal.principalId],
        );
        const allowed = new Set(res.rows.map((r) => ws(r.workspace_id)));
        await stack.authorizeGate;
        return requested.filter((k) => allowed.has(k));
      },
      ...options.hub,
    });

    const relayClient = await db.createSessionClient();
    const relay = new SinvalPgRelay({
      sessionClient: relayClient,
      schema,
      useAdvisoryLock: false,
      minPollMs: 5,
      maxPollMs: 20,
      pageSize: 5,
      txidSpan,
      maintenanceIntervalMs: null,
      onTick: (tick) => {
        hub.onTick(tick);
      },
    });
    await relay.initializeCursor();
    if (options.autoRelay ?? true) {
      await relay.start();
    }

    let address: string;
    let handler: ((request: Request) => Promise<Response>) | null = null;
    let closeServer: () => Promise<void>;
    if (adapter === 'fastify') {
      const app = Fastify({ logger: false });
      await app.register(sinvalFastify, {
        hub,
        getPrincipal: (req) => {
          const tenantId = req.headers['x-tenant'];
          const principalId = req.headers['x-principal'];
          return typeof tenantId === 'string' && typeof principalId === 'string'
            ? { tenantId, principalId }
            : null;
        },
      });
      address = await app.listen({ port: 0, host: '127.0.0.1' });
      closeServer = () => app.close();
    } else {
      const webHandler = createSinvalHandler({
        hub,
        getPrincipal: (req) => {
          const tenantId = req.headers.get('x-tenant');
          const principalId = req.headers.get('x-principal');
          return tenantId !== null && principalId !== null ? { tenantId, principalId } : null;
        },
      });
      handler = webHandler;
      const listener = getRequestListener((req) =>
        new URL(req.url).pathname === '/sinval/events'
          ? webHandler(req)
          : new Response('not found', { status: 404 }),
      );
      const server = createServer((req, res) => {
        void listener(req, res);
      });
      await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
      address = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
      closeServer = async () => {
        server.closeAllConnections();
        await new Promise<void>((resolve) => {
          server.close(() => {
            resolve();
          });
        });
      };
    }

    const stack: Stack = {
      adapter,
      schema,
      relay,
      hub,
      handler,
      baseUrl: address,
      events,
      authorizeGate: null,
      url: (scopes) =>
        `${address}/sinval/events?${scopes.map((s) => `scope=${encodeURIComponent(s)}`).join('&')}`,
      open: (tenantId, principalId, scopes, lastEventId = null) =>
        SseTestClient.open(stack.url(scopes), {
          headers: { 'x-tenant': tenantId, 'x-principal': principalId },
          lastEventId,
        }),
      emit: async (tenantId, workspaceId, entityId, tx) => {
        await emitHint(
          tx ?? db.pool,
          contract,
          'item.changed',
          { tenantId, scope: { workspaceId }, entityId },
          { schema },
        );
      },
      grant: async (tenantId, principalId, workspaceId) => {
        await db.pool.query(
          `INSERT INTO "${schema}".memberships VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
          [tenantId, principalId, workspaceId],
        );
      },
      stop: async () => {
        await relay.stop();
        hub.close();
        await closeServer();
        await relayClient.end();
      },
    };
    return stack;
  }

  /**
   * The standalone service, driven as a non-Node backend would drive it. Authorization runs
   * `sinval_allowed_scopes` on its own pool; the test's gate is a shared advisory lock that the
   * function takes after reading memberships, so holding it exclusively holds authorization at
   * exactly the point the in-process authorizer awaits `authorizeGate`.
   */
  async function startStandaloneStack(
    schema: string,
    txidSpan: bigint,
    events: SinvalHubEvent[],
    options: Parameters<typeof startStackFor>[1] = {},
  ): Promise<Stack> {
    const gateKey = `hashtext('${schema}:authorize-gate')`;
    await db.pool.query(`
      CREATE FUNCTION "${schema}".sinval_allowed_scopes(tenant text, principal text, requested text[])
      RETURNS text[] LANGUAGE plpgsql AS $fn$
      DECLARE
        allowed text[];
      BEGIN
        SELECT coalesce(array_agg("${schema}".sinval_scope_key('workspace',
                 jsonb_build_object('workspaceId', m.workspace_id))), '{}')
          INTO allowed
          FROM "${schema}".memberships m
         WHERE m.tenant_id = tenant AND m.principal_id = principal;
        PERFORM pg_advisory_lock_shared(${gateKey});
        PERFORM pg_advisory_unlock_shared(${gateKey});
        RETURN ARRAY(SELECT unnest(requested) INTERSECT SELECT unnest(allowed));
      END
      $fn$`);

    // Forward auth: the application answers who the request is.
    const authServer = createServer((req, res) => {
      const tenantId = req.headers['x-tenant'];
      const principalId = req.headers['x-principal'];
      if (typeof tenantId !== 'string' || typeof principalId !== 'string') {
        res.writeHead(401).end();
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ tenantId, principalId }));
    });
    await new Promise<void>((resolve) => authServer.listen(0, '127.0.0.1', resolve));
    const authUrl = `http://127.0.0.1:${(authServer.address() as AddressInfo).port}/whoami`;

    const service = await startStandalone(
      resolveConfig(
        {},
        {
          SINVAL_DATABASE_URL: db.connectionString,
          SINVAL_SCHEMA: schema,
          SINVAL_AUTH_MODE: 'forward',
          SINVAL_FORWARD_AUTH_URL: authUrl,
          SINVAL_FORWARD_AUTH_HEADERS: 'x-tenant,x-principal',
          SINVAL_HOST: '127.0.0.1',
          SINVAL_PORT: '0',
          SINVAL_TXID_SPAN: String(txidSpan),
        },
      ),
      {
        logger: false,
        startRelay: options.autoRelay ?? true,
        hub: {
          heartbeatMs: 200,
          replayPageSize: 7,
          onEvent: (e) => events.push(e),
          ...options.hub,
        },
        relay: {
          useAdvisoryLock: false,
          minPollMs: 5,
          maxPollMs: 20,
          pageSize: 5,
          maintenanceIntervalMs: null,
        },
      },
    );

    const gateClient = await db.createSessionClient();
    let gate: Promise<void> | null = null;
    let gateLocked: Promise<unknown> = Promise.resolve();
    const address = service.url;
    const stack: Stack = {
      adapter: 'standalone',
      schema,
      relay: service.relay,
      hub: service.hub,
      handler: null,
      baseUrl: address,
      events,
      get authorizeGate() {
        return gate;
      },
      set authorizeGate(value) {
        gate = value;
        if (value !== null) {
          gateLocked = gateClient.query(`SELECT pg_advisory_lock(${gateKey})`);
          void value.then(() => gateClient.query(`SELECT pg_advisory_unlock(${gateKey})`));
        }
      },
      url: (scopes) =>
        `${address}/sinval/events?${scopes.map((sc) => `scope=${encodeURIComponent(sc)}`).join('&')}`,
      open: async (tenantId, principalId, scopes, lastEventId = null) => {
        await gateLocked;
        return SseTestClient.open(stack.url(scopes), {
          headers: { 'x-tenant': tenantId, 'x-principal': principalId },
          lastEventId,
        });
      },
      emit: async (tenantId, workspaceId, entityId, tx) => {
        await (tx ?? db.pool).query(
          `SELECT "${schema}".sinval_emit_hint($1, 'workspace', $2::jsonb, 'item.changed', $3)`,
          [tenantId, JSON.stringify({ workspaceId }), entityId],
        );
      },
      grant: async (tenantId, principalId, workspaceId) => {
        await db.pool.query(
          `INSERT INTO "${schema}".memberships VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
          [tenantId, principalId, workspaceId],
        );
      },
      stop: async () => {
        await service.stop();
        await gateClient.end();
        await new Promise<void>((resolve) => {
          authServer.close(() => {
            resolve();
          });
        });
      },
    };
    return stack;
  }

  /** Revoke `workspaceId` (or every scope) for a principal in one transaction, as an app would. */
  async function revoke(
    s: Stack,
    tenantId: string,
    principalId: string,
    workspaceId: string | null,
  ): Promise<void> {
    await withTenantTransaction(db.pool, tenantId, async (tx) => {
      await tx.query(
        `DELETE FROM "${s.schema}".memberships
          WHERE tenant_id = $1 AND principal_id = $2 AND ($3::text IS NULL OR workspace_id = $3)`,
        [tenantId, principalId, workspaceId],
      );
      const scopeKey = workspaceId === null ? SINVAL_ALL_SCOPES : ws(workspaceId);
      if (s.adapter === 'standalone') {
        await tx.query(`SELECT "${s.schema}".sinval_emit_revocation($1, $2, $3)`, [
          tenantId,
          principalId,
          scopeKey,
        ]);
      } else {
        await emitRevocation(tx, { tenantId, principalId, scopeKey }, { schema: s.schema });
      }
    });
  }

  describe.each(ADAPTERS)('through the %s adapter', (adapter) => {
    const startStack = (options?: Parameters<typeof startStackFor>[1]) =>
      startStackFor(adapter, options);

    it('I-3: zero cross-tenant hints, even when two tenants use the same scope key', async () => {
      const s = await startStack();
      try {
        await s.grant('tenant-a', 'alice', 'ws-1');
        await s.grant('tenant-b', 'bob', 'ws-1');
        const alice = await s.open('tenant-a', 'alice', [ws('ws-1')]);
        const bob = await s.open('tenant-b', 'bob', [ws('ws-1')]);
        expect([alice.status, bob.status]).toEqual([200, 200]);
        await alice.waitFor(() => alice.lastEventId !== null, 5000, 'initial cursor');
        await bob.waitFor(() => bob.lastEventId !== null, 5000, 'initial cursor');

        // Concurrent writers in both tenants, same workspace id and therefore same scope key.
        await Promise.all(
          Array.from({ length: 60 }, async (_, i) => {
            const tenant = i % 2 === 0 ? 'tenant-a' : 'tenant-b';
            await sleep(i % 7);
            await s.emit(tenant, 'ws-1', `${tenant}:${i}`);
          }),
        );
        await alice.waitFor(() => alice.hintIds.length >= 30, 5000, 'alice hints');
        await bob.waitFor(() => bob.hintIds.length >= 30, 5000, 'bob hints');
        await sleep(100);

        expect(alice.hintIds.every((id) => id.startsWith('tenant-a:'))).toBe(true);
        expect(bob.hintIds.every((id) => id.startsWith('tenant-b:'))).toBe(true);
        expect(new Set(alice.hintIds).size).toBe(30);
        expect(new Set(bob.hintIds).size).toBe(30);

        // Subscribing to a scope the principal is not a member of is refused outright.
        const intruder = await s.open('tenant-a', 'alice', [ws('ws-1'), ws('ws-secret')]);
        expect(intruder.status).toBe(403);
        const anonymous = await SseTestClient.open(s.url([ws('ws-1')]));
        expect(anonymous.status).toBe(401);
        const forged = await s.open('tenant-a', 'alice', [ws('ws-1')], 'v1:9:not-a-cursor');
        expect(forged.status).toBe(400);
        const noScopes = await s.open('tenant-a', 'alice', []);
        expect(noScopes.status).toBe(400);

        await alice.disconnect();
        await bob.disconnect();
      } finally {
        await s.stop();
      }
    });

    it('I-4: a revocation stops hints that commit after it, including ones ordered before it in the same tick', async () => {
      const s = await startStack({ autoRelay: false });
      try {
        await s.grant('tenant-a', 'alice', 'ws-1');
        await s.grant('tenant-a', 'alice', 'ws-2');
        const alice = await s.open('tenant-a', 'alice', [ws('ws-1'), ws('ws-2')]);
        await s.relay.tickOnce();
        await alice.waitFor(() => alice.lastEventId !== null, 5000, 'initial cursor');

        await s.emit('tenant-a', 'ws-1', 'before-revoke');
        await s.relay.tickOnce();
        await alice.waitFor(() => alice.hintIds.includes('before-revoke'), 5000, 'pre-revoke hint');

        // The hard case: T1 gets the LOWER txid (it starts first) but commits AFTER the revocation,
        // so inside the next tick its row is ordered before the revocation row.
        const t1 = await db.pool.connect();
        try {
          await t1.query('BEGIN');
          await s.emit('tenant-a', 'ws-1', 'committed-after-revoke', t1);
          await revoke(s, 'tenant-a', 'alice', 'ws-1');
          await t1.query('COMMIT');
        } finally {
          t1.release();
        }
        await s.emit('tenant-a', 'ws-1', 'later-ws-1');
        await s.emit('tenant-a', 'ws-2', 'still-allowed-ws-2');
        const revokedAt = Date.now();
        await s.relay.tickOnce();

        await alice.waitFor(() => alice.hintIds.includes('still-allowed-ws-2'), 5000, 'ws-2 hint');
        const revoked = alice.framesOf('revoked');
        expect(revoked).toHaveLength(1);
        expect(revoked[0]!.scopes).toEqual([ws('ws-1')]);
        expect(Date.now() - revokedAt).toBeLessThan(1000);
        expect(alice.hintIds).not.toContain('committed-after-revoke');
        expect(alice.hintIds).not.toContain('later-ws-1');
        expect(alice.isOpen).toBe(true);

        // Revoking the last scope closes the stream.
        await revoke(s, 'tenant-a', 'alice', null);
        await s.emit('tenant-a', 'ws-2', 'after-full-revoke');
        await s.relay.tickOnce();
        await alice.waitFor(() => !alice.isOpen, 5000, 'stream to close');
        expect(alice.framesOf('revoked').at(-1)!.scopes).toEqual([ws('ws-2')]);
        expect(alice.hintIds).not.toContain('after-full-revoke');
        expect(s.events).toContainEqual(
          expect.objectContaining({ type: 'closed', reason: 'revoked' }),
        );

        // A reconnect is refused: authorization reads the committed membership change.
        const retry = await s.open('tenant-a', 'alice', [ws('ws-2')], alice.lastEventId);
        expect(retry.status).toBe(403);
      } finally {
        await s.stop();
      }
    });

    it('I-4: a revocation that commits while the connection is being authorized still applies', async () => {
      const s = await startStack({ autoRelay: false });
      try {
        await s.grant('tenant-a', 'alice', 'ws-1');
        let release!: () => void;
        s.authorizeGate = new Promise((r) => {
          release = r;
        });
        const opening = s.open('tenant-a', 'alice', [ws('ws-1')]);
        let settled = false;
        void opening.then(() => {
          settled = true;
        });
        // Wait until authorization has read the (still present) membership.
        await sleep(150);
        await revoke(s, 'tenant-a', 'alice', 'ws-1');
        await s.emit('tenant-a', 'ws-1', 'must-not-arrive');
        await s.relay.tickOnce();
        await sleep(50);
        // The window really opened: authorization was still held when the revocation was relayed.
        expect(settled).toBe(false);
        release();

        const alice = await opening;
        expect(alice.status).toBe(200); // Authorized against the pre-revocation read...
        await alice.waitFor(() => !alice.isOpen, 5000, 'stream to close'); // ...but the revocation, registered first, closes it at once.
        expect(alice.framesOf('revoked')).toHaveLength(1);
        expect(alice.hintIds).toHaveLength(0);
      } finally {
        s.authorizeGate = null;
        await s.stop();
      }
    });

    it('I-5: reconnecting with Last-Event-ID replays exactly what was missed', async () => {
      const s = await startStack();
      try {
        await s.grant('tenant-a', 'alice', 'ws-1');
        await s.grant('tenant-a', 'alice', 'ws-2');
        const first = await s.open('tenant-a', 'alice', [ws('ws-1')]);
        await first.waitFor(() => first.lastEventId !== null, 5000, 'initial cursor');
        for (let i = 0; i < 5; i++) await s.emit('tenant-a', 'ws-1', `online-${i}`);
        await first.waitFor(() => first.hintIds.length === 5, 5000, 'online hints');
        // Wait for the cursor to move past the last hint, then drop.
        await first.waitFor(
          () => first.frames.at(-1)?.kind !== 'hint' || first.frames.at(-1)!.id !== undefined,
          5000,
        );
        await sleep(300);
        await first.disconnect();
        const resumeFrom = first.lastEventId;

        for (let i = 0; i < 23; i++) await s.emit('tenant-a', 'ws-1', `offline-${i}`);
        await s.emit('tenant-a', 'ws-2', 'other-scope'); // Not subscribed: must not replay.
        await s.emit('tenant-b', 'ws-1', 'other-tenant');

        const second = await s.open('tenant-a', 'alice', [ws('ws-1')], resumeFrom);
        await second.waitFor(() => second.hintIds.length >= 23, 5000, 'replayed hints');
        await s.emit('tenant-a', 'ws-1', 'live-after-replay');
        await second.waitFor(() => second.hintIds.includes('live-after-replay'), 5000, 'live hint');

        expect(second.hintIds).toEqual([
          ...Array.from({ length: 23 }, (_, i) => `offline-${i}`),
          'live-after-replay',
        ]);
        expect(second.framesOf('resync_required')).toHaveLength(0);
        expect(s.events).toContainEqual(
          expect.objectContaining({ type: 'replayed', hints: 23, outcome: 'complete' }),
        );
        await second.disconnect();
      } finally {
        await s.stop();
      }
    });

    it('I-5: a cursor older than retention gets one resync_required, then live hints resume', async () => {
      const span = 10n;
      const s = await startStack({ txidSpan: span });
      const maintainer = await db.createSessionClient();
      try {
        await ensurePartitionHeadroom(db.pool, {
          schema: s.schema,
          txidSpan: span,
          aheadPartitions: 6,
        });
        await s.grant('tenant-a', 'alice', 'ws-1');
        const first = await s.open('tenant-a', 'alice', [ws('ws-1')]);
        await first.waitFor(() => first.lastEventId !== null, 5000, 'initial cursor');
        await first.disconnect();

        for (let i = 0; i < 60; i++) {
          await ensurePartitionHeadroom(db.pool, {
            schema: s.schema,
            txidSpan: span,
            aheadPartitions: 6,
          });
          await s.emit('tenant-a', 'ws-1', `offline-${i}`);
        }
        await sleep(200); // Let the relay persist a leader snapshot past the old partitions.
        const pruned = await pruneExpiredPartitions(maintainer, { schema: s.schema });
        expect(pruned.detached.length).toBeGreaterThan(0);

        const second = await s.open('tenant-a', 'alice', [ws('ws-1')], first.lastEventId);
        await second.waitFor(() => second.framesOf('resync_required').length === 1, 5000, 'resync');
        await ensurePartitionHeadroom(db.pool, {
          schema: s.schema,
          txidSpan: span,
          aheadPartitions: 6,
        });
        await s.emit('tenant-a', 'ws-1', 'live-after-resync');
        await second.waitFor(() => second.hintIds.includes('live-after-resync'), 5000, 'live hint');

        const resync = second.framesOf('resync_required');
        expect(resync).toHaveLength(1);
        expect(resync[0]!.reason).toBe('retention_expired');
        expect(resync[0]!.scopes).toEqual([ws('ws-1')]);
        expect(second.hintIds).toEqual(['live-after-resync']);
        await second.disconnect();
      } finally {
        await maintainer.end();
        await s.stop();
      }
    });

    it('evicts a slow consumer instead of buffering without bound; its reconnect loses nothing', async () => {
      const s = await startStack({ hub: { highWaterBytes: 2048 } });
      try {
        await s.grant('tenant-a', 'alice', 'ws-1');
        // A sink whose client never reads: everything written stays buffered.
        let buffered = 0;
        const written: string[] = [];
        const slowSink: SinvalSink = {
          write: (chunk) => {
            buffered += chunk.length;
            written.push(chunk);
          },
          get bufferedBytes() {
            return buffered;
          },
          close: () => undefined,
        };
        const conn = await s.hub.connect({
          principal: { tenantId: 'tenant-a', principalId: 'alice' },
          scopeKeys: [ws('ws-1')],
          sink: slowSink,
        });
        conn.start();
        const reason = conn.closed;
        // Hints are owed only from the connection's starting snapshot, sent as its first heartbeat.
        for (let i = 0; i < 500 && !written.some((c) => c.includes('id: ')); i++) await sleep(10);
        expect(written.join('')).toContain('id: ');
        for (let i = 0; i < 80; i++) await s.emit('tenant-a', 'ws-1', `burst-${i}`);
        expect(await Promise.race([reason, sleep(5000).then(() => 'timeout')])).toBe<
          SinvalCloseReason | 'timeout'
        >('evicted_slow_consumer');
        expect(s.hub.connectionCount).toBe(0);

        // The client only ever received a prefix of what was written (the rest died in the socket
        // buffer). Model the worst useful case: it got the first half of the frames.
        const blocks = written
          .join('')
          .split('\n\n')
          .filter((b) => b.trim().length > 0);
        const received: string[] = [];
        let lastId: string | null = null;
        for (const block of blocks.slice(0, Math.floor(blocks.length / 2))) {
          const entity = /"entityId":"([^"]+)"/.exec(block)?.[1];
          const id = /^id: (.*)$/m.exec(block)?.[1];
          if (entity !== undefined) received.push(entity);
          if (id !== undefined) lastId = id;
        }
        expect(received.length).toBeLessThan(80);

        // Resume from the last id the client got: replay delivers the rest.
        const resumed = await s.open('tenant-a', 'alice', [ws('ws-1')], lastId);
        const missing = () => {
          const got = new Set([...received, ...resumed.hintIds]);
          return Array.from({ length: 80 }, (_, i) => `burst-${i}`).filter((id) => !got.has(id));
        };
        await resumed
          .waitFor(() => missing().length === 0, 5000, 'all 80 hints')
          .catch((err: unknown) => {
            throw new Error(`${String(err)} Missing: ${missing().join(', ')}`);
          });
        await resumed.disconnect();
      } finally {
        await s.stop();
      }
    });

    it('end to end over HTTP: concurrent writers and randomly dropping clients lose no hints', async () => {
      const s = await startStack();
      const rand = seededRandom(
        Number.parseInt(process.env.SINVAL_TEST_SEEDS?.split(',')[0] ?? '17', 10),
      );
      try {
        const clients = ['p1', 'p2', 'p3'];
        for (const p of clients) await s.grant('tenant-a', p, 'ws-1');
        const seen = new Map<string, Set<string>>(clients.map((p) => [p, new Set()]));
        let writing = true;

        // A fresh connection only owes hints that commit after its starting snapshot (anything older
        // is what the client loads over HTTP when it connects). So every client holds a cursor before
        // the first writer starts; after that, every reconnect resumes with Last-Event-ID.
        const initial = await Promise.all(
          clients.map(async (p) => {
            const c = await s.open('tenant-a', p, [ws('ws-1')]);
            await c.waitFor(() => c.lastEventId !== null, 5000, `${p} initial cursor`);
            return c;
          }),
        );

        const runClient = async (principal: string, first: SseTestClient) => {
          let conn = first;
          const collect = (c: SseTestClient) => {
            for (const id of c.hintIds) seen.get(principal)!.add(id);
          };
          while (writing) {
            await sleep(20 + Math.floor(rand() * 120));
            collect(conn);
            await conn.disconnect();
            collect(conn);

            conn = await s.open('tenant-a', principal, [ws('ws-1')], conn.lastEventId);
          }
          return conn;
        };
        const readers = clients.map((p, i) => runClient(p, initial[i]!));

        const committed: string[] = [];
        await Promise.all(
          Array.from({ length: 30 }, async (_, i) => {
            const c = await db.pool.connect();
            try {
              await sleep(Math.floor(rand() * 40));
              await c.query('BEGIN');
              await s.emit('tenant-a', 'ws-1', `w-${i}`, c);
              await sleep(Math.floor(rand() * 80));
              if (rand() < 0.15) {
                await c.query('ROLLBACK');
              } else {
                await c.query('COMMIT');
                committed.push(`w-${i}`);
              }
            } finally {
              c.release();
            }
          }),
        );
        await sleep(200);
        writing = false;
        const finals = await Promise.all(readers);
        for (const [i, conn] of finals.entries()) {
          const principal = clients[i]!;
          const missing = () =>
            committed.filter((id) => !seen.get(principal)!.has(id) && !conn.hintIds.includes(id));
          await conn
            .waitFor(() => missing().length === 0, 5000, `${principal} to see every committed hint`)
            .catch((err: unknown) => {
              throw new Error(`${String(err)} Missing: ${missing().join(', ')}`);
            });
          for (const id of conn.hintIds) seen.get(principal)!.add(id);
          await conn.disconnect();
          expect([...seen.get(principal)!].sort()).toEqual([...committed].sort());
        }
      } finally {
        await s.stop();
      }
    });

    // The test above drives the hub through a hand-written sink. This one drives the Web handler's
    // own byte accounting: a reader that stops reading must be evicted by what IT has not read, and
    // resuming from the last id it did read must lose nothing.
    it.runIf(adapter === 'web')(
      'the Web handler evicts a reader that stops reading; resuming from what it read loses nothing',
      async () => {
        const s = await startStack({ hub: { highWaterBytes: 2048 } });
        try {
          await s.grant('tenant-a', 'alice', 'ws-1');
          const res = await s.handler!(
            new Request(s.url([ws('ws-1')]), {
              headers: { 'x-tenant': 'tenant-a', 'x-principal': 'alice' },
            }),
          );
          expect(res.status).toBe(200);
          const reader = res.body!.getReader();
          const decoder = new TextDecoder();
          let text = '';
          // Hints are owed only from the starting cursor (sent as the first heartbeat). Read until
          // it arrives, then stop reading, like a stalled browser tab or network.
          while (!text.includes('id: ')) {
            const { value, done } = await reader.read();
            if (done) throw new Error('The stream ended before the first cursor.');
            text += decoder.decode(value, { stream: true });
          }

          const evicted = () =>
            s.events.some((e) => e.type === 'closed' && e.reason === 'evicted_slow_consumer');
          for (let i = 0; i < 80; i++) await s.emit('tenant-a', 'ws-1', `burst-${i}`);
          for (let i = 0; i < 500 && !evicted(); i++) await sleep(10);
          expect(evicted()).toBe(true);
          expect(s.hub.connectionCount).toBe(0);

          // What the client actually receives is whatever the stream had handed over before the
          // eviction; the unread bytes are dropped with the connection.
          for (;;) {
            const { value, done } = await reader.read();
            if (done) break;
            text += decoder.decode(value, { stream: true });
          }
          const received: string[] = [];
          let lastId: string | null = null;
          for (const block of text.split('\n\n')) {
            const entity = /"entityId":"([^"]+)"/.exec(block)?.[1];
            const id = /^id: (.*)$/m.exec(block)?.[1];
            if (entity !== undefined) received.push(entity);
            if (id !== undefined) lastId = id;
          }
          expect(received.length).toBeLessThan(80);

          const resumed = await s.open('tenant-a', 'alice', [ws('ws-1')], lastId);
          const missing = () => {
            const got = new Set([...received, ...resumed.hintIds]);
            return Array.from({ length: 80 }, (_, i) => `burst-${i}`).filter((id) => !got.has(id));
          };
          await resumed
            .waitFor(() => missing().length === 0, 5000, 'all 80 hints')
            .catch((err: unknown) => {
              throw new Error(`${String(err)} Missing: ${missing().join(', ')}`);
            });
          await resumed.disconnect();
        } finally {
          await s.stop();
        }
      },
    );
  });
});
