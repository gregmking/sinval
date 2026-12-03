import Fastify, { type FastifyInstance } from 'fastify';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  EpochFence,
  SinvalEventSource,
  parseEpoch,
  type SinvalSourceStatus,
} from '@sinvaljs/client';
import {
  SINVAL_EPOCH_HEADER,
  compareSnapshots,
  defineSinvalContract,
  encodeScopeKey,
  parsePgSnapshot,
} from '@sinvaljs/core';
import { setSinvalEpoch, sinvalFastify } from '@sinvaljs/fastify';
import {
  SinvalPgRelay,
  emitHint,
  emitRevocation,
  ensureSinvalSchema,
  readSinvalEpoch,
} from '@sinvaljs/pg';
import { SinvalCutover, SinvalQueryBridge, sinvalMeta } from '@sinvaljs/tanstack-query';
import { SinvalHub } from '@sinvaljs/server';
import { SinvalSWRBridge } from '@sinvaljs/swr';
import { unstable_serialize } from 'swr';
import { QueryClient, QueryObserver } from '@tanstack/query-core';
import type { Client, PoolClient } from 'pg';
import { seededRandom } from './reference-subscriber.js';
import { startTestPostgres, type TestPostgresHarness } from './test-db.js';

const contract = defineSinvalContract({
  scopes: { workspace: z.object({ workspaceId: z.string().min(1) }) },
  events: {
    'item.changed': { scope: 'workspace', hasEntityId: true },
    'run.committed': { scope: 'workspace', hasEntityId: true },
  },
});
const ws = (workspaceId: string) => encodeScopeKey('workspace', { workspaceId });
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const TENANT = 'tenant-a';

async function waitUntil(pred: () => boolean, timeoutMs: number, what: string): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!pred()) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what}.`);
    await sleep(10);
  }
}

/** Run `fn` in a REPEATABLE READ transaction, retrying serialization failures. */
async function repeatableRead<T>(c: PoolClient, fn: () => Promise<T>): Promise<T> {
  for (;;) {
    await c.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
    try {
      const out = await fn();
      await c.query('COMMIT');
      return out;
    } catch (err) {
      await c.query('ROLLBACK');
      if ((err as { code?: string }).code !== '40001') throw err;
    }
  }
}

describe('Milestone 3 gate: client, epochs, and cutover over real PostgreSQL', () => {
  let db: TestPostgresHarness;
  let started = false;

  beforeAll(async () => {
    db = await startTestPostgres();
    started = true;
  });
  afterAll(async () => {
    if (started) await db.stop();
  });

  describe('Invariant I-6 (a): epochs order data exactly, and fencing never regresses', () => {
    interface Response {
      readonly value: number;
      readonly epoch: string | null;
      /** The writer's own snapshot as PostgreSQL reports it, without its txid made visible. */
      readonly raw: string;
      readonly kind: 'write' | 'read';
    }

    /**
     * Deliver responses, in order, through the SWR adapter's fenced fetcher into an SWR-shaped
     * cache. Returns what ends up cached, every value the cache held, and whether the adapter
     * asked for a revalidation (a concurrent response).
     */
    async function throughSwr(
      deliveries: readonly { readonly value: number; readonly epoch: string | null }[],
    ): Promise<{ cached: number | undefined; history: number[]; revalidate: () => boolean }> {
      const cache = new Map<string, { data?: unknown }>();
      let revalidations = 0;
      const bridge = new SinvalSWRBridge({
        source: { on: () => () => undefined },
        timing: {
          now: () => 0,
          random: () => 0,
          setTimeout: (fn) => {
            fn();
            return 0;
          },
          clearTimeout: () => undefined,
        },
      });
      bridge.attach({
        cache,
        mutate: () => {
          revalidations += 1;
        },
      });
      const queue = [...deliveries];
      const fetcher = bridge.fetcher(async () => {
        const next = queue.shift()!;
        return { data: next.value, epoch: next.epoch };
      });
      const key = ['counter'];
      const history: number[] = [];
      while (queue.length > 0) {
        const value = await fetcher(key);
        cache.set(unstable_serialize(key), { data: value });
        history.push(value);
      }
      bridge.dispose();
      return {
        cached: history.at(-1),
        history,
        revalidate: () => revalidations > 0,
      };
    }

    async function workload(
      schema: string,
      seed: number,
    ): Promise<{ responses: Response[]; final: number }> {
      await db.pool.query(
        `CREATE TABLE "${schema}".counter (id int PRIMARY KEY, value int NOT NULL)`,
      );
      await db.pool.query(`CREATE TABLE "${schema}".noise (v int)`);
      await db.pool.query(`INSERT INTO "${schema}".counter VALUES (1, 0)`);
      const rand = seededRandom(seed);
      const responses: Response[] = [];
      const snapshotOf = async (c: PoolClient) =>
        (await c.query<{ s: string }>('SELECT pg_current_snapshot()::text AS s')).rows[0]!.s;

      const task = async (kind: 'write' | 'read' | 'noise') => {
        const c = await db.pool.connect();
        try {
          await sleep(Math.floor(rand() * 30));
          const r = await repeatableRead(c, async () => {
            if (kind === 'noise') {
              await c.query(`INSERT INTO "${schema}".noise VALUES (1)`);
              await sleep(Math.floor(rand() * 20));
              return null;
            }
            const sql =
              kind === 'write'
                ? `UPDATE "${schema}".counter SET value = value + 1 WHERE id = 1 RETURNING value`
                : `SELECT value FROM "${schema}".counter WHERE id = 1`;
            const value = (await c.query<{ value: number }>(sql)).rows[0]!.value;
            await sleep(Math.floor(rand() * 20)); // Hold the transaction open to overlap others.
            const { epoch } = await readSinvalEpoch(c);
            return { value, epoch, raw: await snapshotOf(c), kind };
          });
          if (r !== null) responses.push(r);
        } finally {
          c.release();
        }
      };
      const kinds = Array.from({ length: 90 }, (_, i) =>
        i % 3 === 0 ? 'write' : i % 3 === 1 ? 'read' : 'noise',
      ) as ('write' | 'read' | 'noise')[];
      await Promise.all(kinds.map((k) => task(k)));
      const final = (
        await db.pool.query<{ value: number }>(`SELECT value FROM "${schema}".counter WHERE id = 1`)
      ).rows[0]!.value;
      return { responses, final };
    }

    it('epoch order agrees with data order for every pair of responses', async () => {
      let older = 0;
      let concurrent = 0;
      // Whether the noise writers overlap enough to make some pair concurrent depends on timing,
      // so run more workloads (each checked in full) until one does, up to a bound.
      for (const seed of [11, 12, 13, 14, 15]) {
        if (concurrent > 0) break;
        const schema = await db.createIsolatedSchema();
        const { responses, final } = await workload(schema, seed);
        expect(final).toBe(30);
        expect(responses.every((r) => r.epoch !== null)).toBe(true);
        ({ older, concurrent } = checkPairs(responses, older, concurrent));
      }
      expect(older).toBeGreaterThan(100);
      expect(concurrent).toBeGreaterThan(0); // The noise writers make the order genuinely partial.
    });

    function checkPairs(
      responses: readonly Response[],
      older: number,
      concurrent: number,
    ): { older: number; concurrent: number } {
      for (const a of responses) {
        for (const b of responses) {
          const order = compareSnapshots(parseEpoch(a.epoch)!, parseEpoch(b.epoch)!);
          if (order === 'older') {
            older++;
            expect(a.value).toBeLessThanOrEqual(b.value);
          } else if (order === 'equal') {
            expect(a.value).toBe(b.value);
          } else if (order === 'concurrent') {
            concurrent++;
          }
        }
      }
      return { older, concurrent };
    }

    it('over 50 delivery orders the fenced cache never decreases and converges to the database', async () => {
      const schema = await db.createIsolatedSchema();
      const { responses, final } = await workload(schema, 23);
      const c = await db.pool.connect();
      try {
        for (let seed = 1; seed <= 50; seed++) {
          const rand = seededRandom(seed);
          const order = [...responses].sort(() => rand() - 0.5);
          const fence = new EpochFence();
          let cached: number | undefined;
          let needsRefetch = false;
          for (const r of order) {
            const decision = fence.offer('counter', parseEpoch(r.epoch));
            if (decision === 'accept') {
              if (cached !== undefined) expect(r.value).toBeGreaterThanOrEqual(cached);
              cached = r.value;
            } else if (decision === 'concurrent') {
              needsRefetch = true;
            }
          }
          if (needsRefetch) {
            // What the bridge does on a concurrent result: refetch. A read that starts now sees both.
            const fresh = await repeatableRead(c, async () => ({
              value: (await c.query<{ value: number }>(`SELECT value FROM "${schema}".counter`))
                .rows[0]!.value,
              epoch: (await readSinvalEpoch(c)).epoch,
            }));
            expect(fence.offer('counter', parseEpoch(fresh.epoch))).toBe('accept');
            cached = fresh.value;
          }
          expect(cached).toBe(final);
        }
      } finally {
        c.release();
      }
    });

    it("negative control: without the writer's own txid, a stale read overwrites a mutation result", async () => {
      const schema = await db.createIsolatedSchema();
      await db.pool.query(
        `CREATE TABLE "${schema}".counter (id int PRIMARY KEY, value int NOT NULL)`,
      );
      await db.pool.query(`INSERT INTO "${schema}".counter VALUES (1, 0)`);
      const w = await db.pool.connect();
      const r = await db.pool.connect();
      try {
        await w.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
        const written = (
          await w.query<{ value: number }>(
            `UPDATE "${schema}".counter SET value = value + 1 RETURNING value`,
          )
        ).rows[0]!.value;
        const writeEpoch = (await readSinvalEpoch(w)).epoch!;
        const writeRaw = (await w.query<{ s: string }>('SELECT pg_current_snapshot()::text AS s'))
          .rows[0]!.s;
        // A read that starts while the write is uncommitted (so it sees the old value)...
        await r.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
        const read = (await r.query<{ value: number }>(`SELECT value FROM "${schema}".counter`))
          .rows[0]!.value;
        const readEpoch = (await readSinvalEpoch(r)).epoch!;
        await r.query('COMMIT');
        await w.query('COMMIT');
        expect([written, read]).toEqual([1, 0]);

        // ...and arrives after the mutation response.
        const exact = new EpochFence();
        exact.offer('k', parseEpoch(writeEpoch));
        expect(exact.offer('k', parseEpoch(readEpoch))).toBe('stale');

        const naive = new EpochFence();
        naive.offer('k', parsePgSnapshot(writeRaw));
        expect(naive.offer('k', parseEpoch(readEpoch))).toBe('accept'); // value 1 -> 0: regression

        // The same through the SWR adapter's fenced fetcher: the mutation result arrives first.
        const exactSwr = await throughSwr([
          { value: written, epoch: writeEpoch },
          { value: read, epoch: readEpoch },
        ]);
        expect(exactSwr.cached).toBe(1);
        const naiveSwr = await throughSwr([
          { value: written, epoch: `e1:${writeRaw}` },
          { value: read, epoch: readEpoch },
        ]);
        expect(naiveSwr.cached).toBe(0); // regression
      } finally {
        w.release();
        r.release();
      }
    });

    it('through the SWR adapter: over 50 delivery orders the cache never decreases and converges', async () => {
      const schema = await db.createIsolatedSchema();
      const { responses, final } = await workload(schema, 29);
      const c = await db.pool.connect();
      try {
        for (let seed = 1; seed <= 50; seed++) {
          const rand = seededRandom(seed);
          const order = [...responses].sort(() => rand() - 0.5);
          const { history, revalidate } = await throughSwr(order);
          for (let i = 1; i < history.length; i++) {
            expect(history[i]).toBeGreaterThanOrEqual(history[i - 1]!);
          }
          let cached = history.at(-1);
          if (revalidate()) {
            // What SWR does on the adapter's mutate(key): fetch again. A read now sees both.
            const fresh = await repeatableRead(c, async () => ({
              value: (await c.query<{ value: number }>(`SELECT value FROM "${schema}".counter`))
                .rows[0]!.value,
              epoch: (await readSinvalEpoch(c)).epoch,
            }));
            cached = (await throughSwr([...order, fresh])).cached;
          }
          expect(cached).toBe(final);
        }
      } finally {
        c.release();
      }
    });

    it('READ COMMITTED yields no epoch rather than a wrong one', async () => {
      const c = await db.pool.connect();
      try {
        await c.query('BEGIN');
        expect(await readSinvalEpoch(c)).toEqual({ epoch: null, reason: 'read_committed' });
        await c.query('COMMIT');
        await c.query('BEGIN ISOLATION LEVEL SERIALIZABLE');
        expect((await readSinvalEpoch(c)).reason).toBe('ok');
        await c.query('COMMIT');
      } finally {
        c.release();
      }
    });
  });

  describe('end to end: SinvalEventSource + bridge against a real hub and REST API', () => {
    interface Stack {
      schema: string;
      app: FastifyInstance;
      base: string;
      relay: SinvalPgRelay;
      relayClient: Client;
      hub: SinvalHub;
      validTokens: Set<string>;
      stop(): Promise<void>;
    }

    async function startStack(): Promise<Stack> {
      const schema = await db.createIsolatedSchema();
      await ensureSinvalSchema(db.pool, { schema });
      await db.pool.query(`
        CREATE TABLE "${schema}".memberships (principal_id text, workspace_id text, PRIMARY KEY (principal_id, workspace_id));
        CREATE TABLE "${schema}".items (id serial PRIMARY KEY, workspace_id text NOT NULL, title text NOT NULL);
        CREATE TABLE "${schema}".runs (id text PRIMARY KEY, workspace_id text NOT NULL, status text NOT NULL, output text NOT NULL DEFAULT '');
      `);
      const validTokens = new Set<string>();
      const isMember = async (principal: string, workspace: string) =>
        (
          await db.pool.query(
            `SELECT 1 FROM "${schema}".memberships WHERE principal_id = $1 AND workspace_id = $2`,
            [principal, workspace],
          )
        ).rowCount === 1;

      const hub = new SinvalHub({
        executor: db.pool,
        schema,
        heartbeatMs: 200,
        authorizeScopes: async (principal, requested) => {
          const res = await db.pool.query<{ workspace_id: string }>(
            `SELECT workspace_id FROM "${schema}".memberships WHERE principal_id = $1`,
            [principal.principalId],
          );
          const allowed = new Set(res.rows.map((r) => ws(r.workspace_id)));
          return requested.filter((k) => allowed.has(k));
        },
      });
      const relayClient = await db.createSessionClient();
      const relay = new SinvalPgRelay({
        sessionClient: relayClient,
        schema,
        useAdvisoryLock: false,
        minPollMs: 5,
        maxPollMs: 20,
        maintenanceIntervalMs: null,
        onTick: (t) => {
          hub.onTick(t);
        },
      });
      await relay.initializeCursor();
      await relay.start();

      const app = Fastify({ logger: false });
      // Tokens look like `<principal>:<nonce>`; only tokens in validTokens are accepted.
      const principalOf = (auth: string | undefined) => {
        const token = auth?.replace(/^Bearer /, '');
        return token !== undefined && validTokens.has(token) ? token.split(':')[0]! : null;
      };
      await app.register(sinvalFastify, {
        hub,
        getPrincipal: (req) => {
          const p = principalOf(req.headers.authorization);
          return p === null ? null : { tenantId: TENANT, principalId: p };
        },
      });
      const listItems = async (c: PoolClient, workspace: string) =>
        (
          await c.query<{ id: number; title: string }>(
            `SELECT id, title FROM "${schema}".items WHERE workspace_id = $1 ORDER BY id`,
            [workspace],
          )
        ).rows;

      app.get<{ Params: { ws: string } }>('/w/:ws/items', async (req, reply) => {
        const p = principalOf(req.headers.authorization);
        if (p === null) return reply.code(401).send();
        if (!(await isMember(p, req.params.ws))) return reply.code(403).send();
        const c = await db.pool.connect();
        try {
          const out = await repeatableRead(c, async () => ({
            items: await listItems(c, req.params.ws),
            epoch: (await readSinvalEpoch(c)).epoch,
          }));
          setSinvalEpoch(reply, out.epoch);
          return out.items;
        } finally {
          c.release();
        }
      });
      app.post<{ Params: { ws: string }; Body: { title: string } }>(
        '/w/:ws/items',
        async (req, reply) => {
          const p = principalOf(req.headers.authorization);
          if (p === null || !(await isMember(p, req.params.ws))) return reply.code(403).send();
          const c = await db.pool.connect();
          try {
            const out = await repeatableRead(c, async () => {
              const id = (
                await c.query<{ id: number }>(
                  `INSERT INTO "${schema}".items (workspace_id, title) VALUES ($1, $2) RETURNING id`,
                  [req.params.ws, req.body.title],
                )
              ).rows[0]!.id;
              await emitHint(
                c,
                contract,
                'item.changed',
                {
                  tenantId: TENANT,
                  scope: { workspaceId: req.params.ws },
                  entityId: String(id),
                },
                { schema },
              );
              return {
                items: await listItems(c, req.params.ws),
                epoch: (await readSinvalEpoch(c)).epoch,
              };
            });
            setSinvalEpoch(reply, out.epoch);
            return out.items;
          } finally {
            c.release();
          }
        },
      );
      app.get<{ Params: { id: string } }>('/runs/:id', async (req) => {
        const res = await db.pool.query(
          `SELECT status, output FROM "${schema}".runs WHERE id = $1`,
          [req.params.id],
        );
        return res.rows[0] ?? null;
      });
      const base = await app.listen({ port: 0, host: '127.0.0.1' });
      return {
        schema,
        app,
        base,
        relay,
        relayClient,
        hub,
        validTokens,
        stop: async () => {
          await relay.stop();
          hub.close();
          await app.close();
          await relayClient.end();
        },
      };
    }

    function viewer(
      s: Stack,
      principal: string,
      token: { value: string },
      onUnauthorized?: () => boolean,
    ) {
      const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
      const source = new SinvalEventSource({
        url: `${s.base}/sinval/events`,
        scopes: [ws('w1')],
        headers: () => ({ authorization: `Bearer ${token.value}` }),
        reconnect: { baseMs: 20, capMs: 200 },
        hiddenGraceMs: null,
        visibility: null,
        online: null,
        ...(onUnauthorized === undefined ? {} : { onUnauthorized }),
      });
      const bridge = new SinvalQueryBridge(queryClient, { source, coalesceMs: 20, jitterMs: 30 });
      const statuses: SinvalSourceStatus[] = [];
      source.on('status', (st) => statuses.push(st));
      const lengths: number[] = [];
      const observer = new QueryObserver(queryClient, {
        queryKey: ['items', 'w1'],
        meta: sinvalMeta({ scopes: [ws('w1')] }),
        queryFn: bridge.queryFn(async ({ signal }) => {
          const res = await fetch(`${s.base}/w/w1/items`, {
            headers: { authorization: `Bearer ${token.value}` },
            signal,
          });
          if (!res.ok) throw new Error(`HTTP ${res.status}`);
          return {
            data: (await res.json()) as { id: number }[],
            epoch: res.headers.get(SINVAL_EPOCH_HEADER),
          };
        }),
      });
      const unsubscribe = observer.subscribe((r) => {
        if (r.data !== undefined) lengths.push(r.data.length);
      });
      source.start();
      const ids = () =>
        (queryClient.getQueryData<{ id: number }[]>(['items', 'w1']) ?? []).map((i) => i.id);
      return {
        queryClient,
        source,
        bridge,
        statuses,
        lengths,
        ids,
        close: () => {
          unsubscribe();
          bridge.dispose();
          source.close();
        },
      };
    }

    const dbIds = async (s: Stack) =>
      (
        await db.pool.query<{ id: number }>(
          `SELECT id FROM "${s.schema}".items WHERE workspace_id = 'w1' ORDER BY id`,
        )
      ).rows.map((r) => r.id);

    it('viewers converge to the database under concurrent writes, mutation responses, and reconnects; no cache ever goes backwards', async () => {
      const s = await startStack();
      const rand = seededRandom(5);
      try {
        const principals = ['v1', 'v2', 'v3', 'v4', 'writer'];
        for (const p of principals) {
          await db.pool.query(`INSERT INTO "${s.schema}".memberships VALUES ($1, 'w1')`, [p]);
          s.validTokens.add(`${p}:t`);
        }
        const viewers = ['v1', 'v2', 'v3', 'v4'].map((p) => viewer(s, p, { value: `${p}:t` }));
        await waitUntil(
          () => viewers.every((v) => v.source.status === 'open'),
          5000,
          'viewers open',
        );

        let writing = true;
        const chaos = (async () => {
          while (writing) {
            await sleep(30 + Math.floor(rand() * 60));
            const v = viewers[Math.floor(rand() * viewers.length)]!;
            v.source.setScopes(v.source.scopes); // Drop and resume from the cursor.
          }
        })();
        // v1 writes too and applies its own mutation responses with setQueryData.
        await Promise.all(
          Array.from({ length: 40 }, async (_, i) => {
            await sleep(Math.floor(rand() * 400));
            const asV1 = i % 4 === 0;
            const res = await fetch(`${s.base}/w/w1/items`, {
              method: 'POST',
              headers: {
                authorization: `Bearer ${asV1 ? 'v1:t' : 'writer:t'}`,
                'content-type': 'application/json',
              },
              body: JSON.stringify({ title: `item ${i}` }),
            });
            expect(res.status).toBe(200);
            if (asV1) {
              viewers[0]!.bridge.setQueryData(
                ['items', 'w1'],
                await res.json(),
                res.headers.get(SINVAL_EPOCH_HEADER),
              );
            }
          }),
        );
        writing = false;
        await chaos;
        const expected = await dbIds(s);
        expect(expected).toHaveLength(40);
        for (const v of viewers) {
          await waitUntil(() => v.ids().join() === expected.join(), 5000, 'viewer to converge');
          // Items are only ever added, so the list length seen by the UI must never shrink.
          for (let i = 1; i < v.lengths.length; i++) {
            expect(v.lengths[i]).toBeGreaterThanOrEqual(v.lengths[i - 1]!);
          }
          v.close();
        }
      } finally {
        await s.stop();
      }
    });

    it('refreshes an expired token on 401, and a revocation purges the cached data', async () => {
      const s = await startStack();
      try {
        await db.pool.query(`INSERT INTO "${s.schema}".memberships VALUES ('v1', 'w1')`);
        s.validTokens.add('v1:fresh');
        const token = { value: 'v1:expired' };
        let refreshed = 0;
        const v = viewer(s, 'v1', token, () => {
          refreshed++;
          token.value = 'v1:fresh';
          return true;
        });
        await waitUntil(() => v.source.status === 'open', 5000, 'open after refresh');
        expect(refreshed).toBe(1);
        await waitUntil(
          () => v.queryClient.getQueryData(['items', 'w1']) !== undefined,
          5000,
          'data',
        );

        await db.pool.query(
          `INSERT INTO "${s.schema}".items (workspace_id, title) VALUES ('w1', 'secret')`,
        );
        const c = await db.pool.connect();
        try {
          await c.query('BEGIN');
          await c.query(`DELETE FROM "${s.schema}".memberships WHERE principal_id = 'v1'`);
          await emitRevocation(
            c,
            { tenantId: TENANT, principalId: 'v1', scopeKey: ws('w1') },
            { schema: s.schema },
          );
          await c.query('COMMIT');
        } finally {
          c.release();
        }
        await waitUntil(() => v.source.status === 'closed', 5000, 'stream closed by revocation');
        await waitUntil(
          () => v.queryClient.getQueryState(['items', 'w1'])?.status === 'error',
          5000,
          'refetch denied',
        );
        expect(v.queryClient.getQueryData(['items', 'w1'])).toBeUndefined();
        v.close();
      } finally {
        await s.stop();
      }
    });

    it('cutover: the stream stays up until the committed run is cached, then hands off', async () => {
      const s = await startStack();
      try {
        await db.pool.query(`INSERT INTO "${s.schema}".memberships VALUES ('v1', 'w1')`);
        await db.pool.query(`INSERT INTO "${s.schema}".runs VALUES ('r1', 'w1', 'running', '')`);
        s.validTokens.add('v1:t');
        const v = viewer(s, 'v1', { value: 'v1:t' });
        new QueryObserver(v.queryClient, {
          queryKey: ['run', 'r1'],
          queryFn: async () =>
            (await fetch(`${s.base}/runs/r1`)).json() as Promise<{
              status: string;
              output: string;
            }>,
        }).subscribe(() => undefined);
        await waitUntil(() => v.source.status === 'open', 5000, 'open');
        await waitUntil(() => v.queryClient.getQueryData(['run', 'r1']) !== undefined, 5000, 'run');

        const cutover = new SinvalCutover(v.queryClient, v.bridge, {
          queryKey: ['run', 'r1'],
          entityId: 'r1',
          events: ['run.committed'],
          streamDone: false,
        });
        const violations: string[] = [];
        cutover.subscribe(() => {
          const data = v.queryClient.getQueryData<{ status: string }>(['run', 'r1']);
          if (!cutover.getSnapshot().showStream && data?.status !== 'completed') {
            violations.push(`hid the stream with run status ${data?.status}`);
          }
        });
        cutover.setStreamDone(true); // The token stream finished...
        await sleep(100);
        expect(cutover.getSnapshot().phase).toBe('awaiting_commit');
        // ...and the agent commits its final output with the commit event, atomically.
        const c = await db.pool.connect();
        try {
          await c.query('BEGIN');
          await c.query(
            `UPDATE "${s.schema}".runs SET status = 'completed', output = 'done' WHERE id = 'r1'`,
          );
          await emitHint(
            c,
            contract,
            'run.committed',
            {
              tenantId: TENANT,
              scope: { workspaceId: 'w1' },
              entityId: 'r1',
            },
            { schema: s.schema },
          );
          await c.query('COMMIT');
        } finally {
          c.release();
        }
        await waitUntil(() => cutover.getSnapshot().phase === 'handed_off', 5000, 'handoff');
        expect(v.queryClient.getQueryData(['run', 'r1'])).toEqual({
          status: 'completed',
          output: 'done',
        });
        expect(violations).toEqual([]);
        cutover.dispose();
        v.close();
      } finally {
        await s.stop();
      }
    });
  });
});
