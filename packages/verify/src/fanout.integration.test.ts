import crypto from 'node:crypto';
import Fastify, { type FastifyInstance } from 'fastify';
import { Redis } from 'ioredis';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  SinvalRedisPublisher,
  SinvalRedisSubscriber,
  decodeStreamStep,
  parseXread,
  type SinvalSubscriberEvent,
} from '@sinvaljs/broker-redis';
import { SinvalEventSource } from '@sinvaljs/client';
import { defineSinvalContract, encodeScopeKey } from '@sinvaljs/core';
import { sinvalFastify } from '@sinvaljs/fastify';
import {
  SinvalPgRelay,
  emitHint,
  emitRevocation,
  ensurePartitionHeadroom,
  ensureSinvalSchema,
  pruneExpiredPartitions,
  type QueryExecutor,
} from '@sinvaljs/pg';
import { SinvalCutover, SinvalQueryBridge, sinvalMeta } from '@sinvaljs/tanstack-query';
import { SinvalHub, type SinvalHubEvent } from '@sinvaljs/server';
import { QueryClient, QueryObserver } from '@tanstack/query-core';
import type { Client } from 'pg';
import { seededRandom } from './reference-subscriber.js';
import { SseTestClient } from './sse-client.js';
import { startTestPostgres, type TestPostgresHarness } from './test-db.js';
import { TcpProxy, startTestRedis, type TestRedis } from './test-redis.js';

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

async function waitUntil(pred: () => boolean, timeoutMs: number, what: () => string) {
  const deadline = Date.now() + timeoutMs;
  while (!pred()) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${what()}.`);
    await sleep(10);
  }
}

/** One isolated sinval deployment: schema, stream key and relay lock of its own. */
interface Deployment {
  readonly schema: string;
  readonly streamKey: string;
  readonly lockKey: bigint;
  readonly txidSpan: bigint;
}

interface Pod {
  readonly name: string;
  readonly hub: SinvalHub;
  readonly relay: SinvalPgRelay | null;
  readonly publisher: SinvalRedisPublisher | null;
  readonly subscriber: SinvalRedisSubscriber | null;
  readonly subscriberEvents: SinvalSubscriberEvent[];
  readonly hubEvents: SinvalHubEvent[];
  /** Errors the relay reported (for example a failed Redis write it will retry). */
  readonly relayErrors: unknown[];
  /** In front of this pod's stream reader; tests stall or cut it. */
  readonly readProxy: TcpProxy;
  /** In front of this pod's publisher connection. */
  readonly writeProxy: TcpProxy;
  readonly base: string;
  readonly app: FastifyInstance;
  open(principal: string, lastEventId?: string | null): Promise<SseTestClient>;
  /** The whole pod dies: relay session, Redis connections, HTTP server and its streams. */
  crash(): Promise<void>;
  /** Only the relay dies (its session is terminated mid-whatever-it-was-doing). */
  crashRelay(): Promise<void>;
  stop(): Promise<void>;
}

describe('Milestone 4 gate (I-7): multi-pod fan-out through Redis/Valkey', () => {
  let db: TestPostgresHarness;
  let redis: TestRedis;
  let started = false;

  beforeAll(async () => {
    db = await startTestPostgres();
    redis = await startTestRedis();
    started = true;
  });
  afterAll(async () => {
    if (started) {
      await redis.stop();
      await db.stop();
    }
  });

  async function deployment(txidSpan = 100_000n): Promise<Deployment> {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan });
    await db.pool.query(
      `CREATE TABLE "${schema}".memberships (
         principal_id text NOT NULL, workspace_id text NOT NULL,
         PRIMARY KEY (principal_id, workspace_id))`,
    );
    return {
      schema,
      txidSpan,
      streamKey: `sinval:${schema}`,
      lockKey: BigInt(crypto.randomBytes(6).readUIntBE(0, 6)) + 1n,
    };
  }

  const grant = (d: Deployment, principal: string, workspace = 'w1') =>
    db.pool.query(`INSERT INTO "${d.schema}".memberships VALUES ($1, $2) ON CONFLICT DO NOTHING`, [
      principal,
      workspace,
    ]);

  const emit = (d: Deployment, entityId: string, tx: QueryExecutor = db.pool) =>
    emitHint(
      tx,
      contract,
      'item.changed',
      { tenantId: TENANT, scope: { workspaceId: 'w1' }, entityId },
      { schema: d.schema },
    );

  /**
   * Fail fast: no offline queue and no automatic command retries, so a cut connection surfaces
   * as an error that sinval itself must handle (ioredis' defaults would mostly hide it). The
   * client still reconnects on its own.
   */
  async function redisClient(port: number): Promise<Redis> {
    const r = new Redis({
      host: '127.0.0.1',
      port,
      lazyConnect: true,
      enableOfflineQueue: false,
      maxRetriesPerRequest: 0,
      retryStrategy: (n) => Math.min(n * 20, 200),
    });
    r.on('error', () => undefined); // Tests cut connections on purpose.
    await r.connect();
    return r;
  }

  /**
   * Trim the stream to exactly `keep` entries and return how many entries were removed. The
   * publisher's `MAXLEN ~` only removes whole internal nodes (up to 100 entries or 4 KB each), so
   * how much it trims depends on how many entries a run produced; a test that needs entries gone
   * can't rely on it. (An earlier version did, and failed whenever a run produced too few entries
   * to trim.) The count comes from XTRIM itself: reading XLEN afterwards races the leader, which
   * may publish in between.
   */
  async function trimStreamTo(d: Deployment, keep: number): Promise<number> {
    const admin = await redisClient(redis.port);
    try {
      return Number(await admin.call('XTRIM', d.streamKey, 'MAXLEN', keep));
    } finally {
      admin.disconnect();
    }
  }

  async function startPod(
    d: Deployment,
    name: string,
    options: {
      maxLen?: number;
      relay?: boolean;
      /** 'xreadgroup' is the broken design, for the negative control only. */
      consumer?: 'xread' | 'xreadgroup';
      /** Extra routes (the app's REST API), added before the server starts. */
      routes?: (app: FastifyInstance) => void;
    } = {},
  ): Promise<Pod> {
    const hubEvents: SinvalHubEvent[] = [];
    const relayErrors: unknown[] = [];
    const subscriberEvents: SinvalSubscriberEvent[] = [];
    const hub = new SinvalHub({
      executor: db.pool,
      schema: d.schema,
      heartbeatMs: 200,
      onEvent: (e) => hubEvents.push(e),
      authorizeScopes: async (principal, requested) => {
        const res = await db.pool.query<{ workspace_id: string }>(
          `SELECT workspace_id FROM "${d.schema}".memberships WHERE principal_id = $1`,
          [principal.principalId],
        );
        const allowed = new Set(res.rows.map((r) => ws(r.workspace_id)));
        return requested.filter((k) => allowed.has(k));
      },
    });

    const readProxy = new TcpProxy(redis.host, redis.port);
    const writeProxy = new TcpProxy(redis.host, redis.port);
    await readProxy.listen();
    await writeProxy.listen();
    const readConn = await redisClient(readProxy.port);
    const writeConn = await redisClient(writeProxy.port);

    let subscriber: SinvalRedisSubscriber | null = null;
    let groupLoop: { running: boolean; done: Promise<void> } | null = null;
    if ((options.consumer ?? 'xread') === 'xread') {
      subscriber = new SinvalRedisSubscriber({
        redis: readConn,
        executor: db.pool,
        schema: d.schema,
        streamKey: d.streamKey,
        blockMs: 200,
        pageSize: 50,
        retryMinMs: 10,
        retryMaxMs: 200,
        onTick: (t) => {
          hub.onTick(t);
        },
        onEvent: (e) => subscriberEvents.push(e),
      });
      await subscriber.start();
    } else {
      // The tempting design: one consumer group, each pod a consumer. Redis hands every entry to
      // ONE consumer, so each pod sees only part of the stream.
      try {
        await readConn.call('XGROUP', 'CREATE', d.streamKey, 'pods', '$', 'MKSTREAM');
      } catch (err) {
        if (!String(err).includes('BUSYGROUP')) throw err;
      }
      const state = { running: true, done: Promise.resolve() };
      state.done = (async () => {
        while (state.running) {
          const raw = await readConn
            .call(
              'XREADGROUP',
              'GROUP',
              'pods',
              name,
              'COUNT',
              100,
              'BLOCK',
              100,
              'STREAMS',
              d.streamKey,
              '>',
            )
            .catch(() => null);
          for (const entry of parseXread(raw)) {
            const decoded = decodeStreamStep(entry.fields);
            if (decoded) hub.onTick(decoded.step);
          }
        }
      })();
      groupLoop = state;
    }

    let relay: SinvalPgRelay | null = null;
    let publisher: SinvalRedisPublisher | null = null;
    const relaySessions: Client[] = [];
    if (options.relay ?? true) {
      publisher = new SinvalRedisPublisher({
        redis: writeConn,
        streamKey: d.streamKey,
        maxLen: options.maxLen ?? 10_000,
        emptyTickFlushMs: 100,
      });
      relay = new SinvalPgRelay({
        connect: async () => {
          const c = await db.createSessionClient();
          c.on('error', () => undefined);
          relaySessions.push(c);
          return c;
        },
        schema: d.schema,
        advisoryLockKey: d.lockKey,
        minPollMs: 5,
        maxPollMs: 20,
        pageSize: 20,
        txidSpan: d.txidSpan,
        maintenanceIntervalMs: null,
        onTick: publisher.publish,
        onError: (err) => relayErrors.push(err),
      });
      await relay.start();
    }

    const app = Fastify({ logger: false });
    await app.register(sinvalFastify, {
      hub,
      getPrincipal: (req) => {
        const p = req.headers['x-principal'];
        return typeof p === 'string' ? { tenantId: TENANT, principalId: p } : null;
      },
    });
    options.routes?.(app);
    const base = await app.listen({ port: 0, host: '127.0.0.1' });

    let stopped = false;
    const shutdown = async (abrupt: boolean) => {
      if (stopped) return;
      stopped = true;
      if (relay) {
        const stopping = relay.stop();
        if (abrupt) {
          // Kill the session under whatever it is doing, like a crashed process.
          for (const c of relaySessions) {
            const pid = (c as unknown as { processID?: number }).processID;
            if (pid)
              await db.pool.query('SELECT pg_terminate_backend($1)', [pid]).catch(() => undefined);
          }
        }
        await stopping;
        for (const c of relaySessions) await c.end().catch(() => undefined);
      }
      if (abrupt) {
        writeProxy.sever();
        readProxy.sever();
      } else {
        await publisher?.close().catch(() => undefined);
      }
      await subscriber?.stop();
      if (groupLoop) {
        groupLoop.running = false;
        await groupLoop.done;
      }
      hub.close();
      if (abrupt) app.server.closeAllConnections();
      await app.close();
      readConn.disconnect();
      writeConn.disconnect();
      await readProxy.close();
      await writeProxy.close();
    };

    return {
      name,
      hub,
      relay,
      publisher,
      subscriber,
      subscriberEvents,
      hubEvents,
      relayErrors,
      readProxy,
      writeProxy,
      base,
      app,
      open: (principal, lastEventId = null) =>
        SseTestClient.open(`${base}/sinval/events?scope=${encodeURIComponent(ws('w1'))}`, {
          headers: { 'x-principal': principal },
          lastEventId,
        }),
      crash: () => shutdown(true),
      crashRelay: async () => {
        if (!relay) return;
        const stopping = relay.stop();
        for (const c of relaySessions) {
          const pid = (c as unknown as { processID?: number }).processID;
          if (pid)
            await db.pool.query('SELECT pg_terminate_backend($1)', [pid]).catch(() => undefined);
        }
        await stopping;
      },
      stop: () => shutdown(false),
    };
  }

  /** Writers commit `count` hints (and roll back others) concurrently. Returns committed ids. */
  async function storm(
    d: Deployment,
    prefix: string,
    count: number,
    seed: number,
    onProgress?: (done: number) => Promise<void> | void,
  ): Promise<string[]> {
    const rand = seededRandom(seed);
    const committed: string[] = [];
    let next = 0;
    const worker = async () => {
      while (next < count) {
        const i = next++;
        const c = await db.pool.connect();
        try {
          await c.query('BEGIN');
          await emit(d, `${prefix}-${i}`, c);
          if (rand() < 0.15) {
            await emit(d, `${prefix}-rolledback-${i}`, c);
            await c.query('ROLLBACK');
            await c.query('BEGIN');
            await emit(d, `${prefix}-${i}`, c);
          }
          await sleep(Math.floor(rand() * 8)); // Overlap transactions: commit order != txid order.
          await c.query('COMMIT');
          committed.push(`${prefix}-${i}`);
        } finally {
          c.release();
        }
        await onProgress?.(committed.length);
      }
    };
    await Promise.all(Array.from({ length: 8 }, worker));
    return committed;
  }

  const missing = (client: SseTestClient, ids: readonly string[]) => {
    const got = new Set(client.hintIds);
    return ids.filter((id) => !got.has(id));
  };

  async function expectAllDelivered(clients: SseTestClient[], ids: readonly string[], ms = 15_000) {
    await waitUntil(
      () => clients.every((c) => missing(c, ids).length === 0),
      ms,
      () =>
        clients
          .map((c, i) => `client ${i}: missing ${missing(c, ids).slice(0, 5).join(', ')}`)
          .join('; '),
    );
  }

  it('every pod delivers every hint to its clients (XREAD fan-out), exactly once without faults', async () => {
    const d = await deployment();
    const pods = [
      await startPod(d, 'a'),
      await startPod(d, 'b'),
      await startPod(d, 'c', { relay: false }),
    ];
    try {
      await grant(d, 'viewer');
      const clients = await Promise.all(pods.flatMap((p) => [p.open('viewer'), p.open('viewer')]));
      await Promise.all(
        clients.map((c) => c.waitFor(() => c.lastEventId !== null, 5000, 'cursor')),
      );
      expect(pods.filter((p) => p.relay?.isLeader === true)).toHaveLength(1);

      const ids = await storm(d, 'h', 200, 1);
      await expectAllDelivered(clients, ids);
      for (const c of clients) {
        expect(c.hintIds.filter((id) => id.includes('rolledback'))).toEqual([]);
        expect(c.hintIds).toHaveLength(ids.length); // No duplicates on the fault-free path.
        expect(c.framesOf('resync_required')).toEqual([]);
      }
      for (const p of pods) {
        // Redis carried every hint. A pod that started before the first leader may check the
        // range up to the relay's starting snapshot in PostgreSQL once; that range is empty.
        expect(p.subscriber!.stats.filledRows).toBe(0);
        expect(p.subscriber!.stats.fills).toBeLessThanOrEqual(1);
        expect(p.hubEvents.filter((e) => e.type === 'resync_sent')).toEqual([]);
      }
      await Promise.all(clients.map((c) => c.disconnect()));
    } finally {
      for (const p of pods) await p.stop();
    }
  });

  it('an idle deployment stays idle: no relay ticks and no stream entries', async () => {
    const d = await deployment();
    const pods = [await startPod(d, 'a'), await startPod(d, 'b')];
    try {
      await grant(d, 'viewer');
      const client = await pods[1]!.open('viewer');
      await client.waitFor(() => client.lastEventId !== null, 5000, 'cursor');
      await emit(d, 'one');
      await client.waitFor(() => client.hintIds.includes('one'), 5000, 'hint');
      await sleep(500); // The leader persists after the tick that carried the hint, then settles.
      await Promise.all(pods.map((p) => p.publisher?.flush() ?? Promise.resolve()));
      const metaUpdatedAt = async () =>
        (
          await db.pool.query<{ u: string }>(
            `SELECT updated_at::text AS u FROM "${d.schema}".sinval_meta WHERE id = 1`,
          )
        ).rows[0]!.u;
      const published = () => pods.reduce((n, p) => n + (p.publisher?.published ?? 0), 0);
      const metaBefore = await metaUpdatedAt();
      const before = published();
      await sleep(2000);
      // Persisting the leader snapshot is a write; it used to move the snapshot every poll, so an
      // idle relay ticked and persisted forever (~18–20 entries per 2 s). Verify the relay writes
      // zero leader_snapshot updates during the idle window (exact, immune to unrelated Postgres
      // autovacuum XIDs) and publishes at most 1 merged empty tick if autovacuum moved the cluster
      // snapshot once.
      expect(await metaUpdatedAt()).toBe(metaBefore);
      expect(published() - before).toBeLessThanOrEqual(1);
      await client.disconnect();
    } finally {
      for (const p of pods) await p.stop();
    }
  });

  it('negative control: with one XREADGROUP consumer group, pods each miss part of the stream', async () => {
    const d = await deployment();
    const a = await startPod(d, 'a', { consumer: 'xreadgroup' });
    const b = await startPod(d, 'b', { consumer: 'xreadgroup', relay: false });
    try {
      await grant(d, 'viewer');
      const clients = [await a.open('viewer'), await b.open('viewer')];
      await Promise.all(
        clients.map((c) => c.waitFor(() => c.lastEventId !== null, 5000, 'cursor')),
      );
      const ids = await storm(d, 'g', 120, 2);
      await sleep(1000);
      const lost = clients.map((c) => missing(c, ids).length);
      // Each entry went to one pod: neither pod's client saw everything...
      expect(lost.every((n) => n > 0)).toBe(true);
      // ...and the hub noticed the broken feed and told its clients to resync rather than
      // silently moving their cursors over the gaps.
      const gaps = [...a.hubEvents, ...b.hubEvents].filter(
        (e) => e.type === 'resync_sent' && e.reason === 'broker_gap',
      );
      expect(gaps.length).toBeGreaterThan(0);
      await Promise.all(clients.map((c) => c.disconnect()));
    } finally {
      await a.stop();
      await b.stop();
    }
  });

  it('leader failover mid-storm: the relay dies, another pod takes over, no pod loses a hint', async () => {
    const d = await deployment();
    const pods = [await startPod(d, 'a'), await startPod(d, 'b')];
    try {
      await grant(d, 'viewer');
      const clients = await Promise.all(pods.map((p) => p.open('viewer')));
      await Promise.all(
        clients.map((c) => c.waitFor(() => c.lastEventId !== null, 5000, 'cursor')),
      );
      await waitUntil(
        () => pods.some((p) => p.relay!.isLeader),
        5000,
        () => 'a leader',
      );
      const leader = pods.find((p) => p.relay!.isLeader)!;
      const other = pods.find((p) => p !== leader)!;

      let crashed = false;
      const ids = await storm(d, 'f', 300, 3, async (done) => {
        if (!crashed && done >= 100) {
          crashed = true;
          await leader.crashRelay();
        }
      });
      await waitUntil(
        () => other.relay!.isLeader,
        5000,
        () => 'the other pod to take over',
      );
      await expectAllDelivered(clients, ids);
      for (const c of clients) expect(c.framesOf('resync_required')).toEqual([]);
      await Promise.all(clients.map((c) => c.disconnect()));
    } finally {
      for (const p of pods) await p.stop();
    }
  });

  it('a whole pod dies: its clients resume on another pod from Last-Event-ID and lose nothing', async () => {
    const d = await deployment();
    const a = await startPod(d, 'a');
    const b = await startPod(d, 'b');
    try {
      await grant(d, 'viewer');
      const onA = await Promise.all([a.open('viewer'), a.open('viewer'), a.open('viewer')]);
      await Promise.all(onA.map((c) => c.waitFor(() => c.lastEventId !== null, 5000, 'cursor')));
      const resumed: SseTestClient[] = [];
      let crashed = false;
      const ids = await storm(d, 'p', 240, 4, async (done) => {
        if (!crashed && done >= 80) {
          crashed = true;
          await a.crash();
          for (const c of onA) {
            await c.ended;
            resumed.push(await b.open('viewer', c.lastEventId));
          }
        }
      });
      await waitUntil(
        () =>
          onA.every(
            (c, i) =>
              resumed[i] !== undefined &&
              missing(c, ids).filter((id) => !resumed[i]!.hintIds.includes(id)).length === 0,
          ),
        15_000,
        () => 'resumed clients to have every hint',
      );
      expect(resumed).toHaveLength(3);
      for (const r of resumed) expect(r.framesOf('resync_required')).toEqual([]);
      // The resumed connections replayed what they missed while moving pods.
      expect(
        b.hubEvents.filter((e) => e.type === 'replayed' && e.outcome === 'complete'),
      ).toHaveLength(3);
      await Promise.all(resumed.map((c) => c.disconnect()));
    } finally {
      await b.stop();
      await a.stop();
    }
  });

  it('a stalled pod whose entries were trimmed fills the gap from PostgreSQL', async () => {
    const d = await deployment();
    const a = await startPod(d, 'a', { maxLen: 10 });
    const b = await startPod(d, 'b', { relay: false });
    try {
      await grant(d, 'viewer');
      const clients = [await a.open('viewer'), await b.open('viewer')];
      await Promise.all(
        clients.map((c) => c.waitFor(() => c.lastEventId !== null, 5000, 'cursor')),
      );
      b.readProxy.pause();
      const ids = await storm(d, 't', 250, 5);
      // The stream no longer holds the start of the backlog.
      expect(await trimStreamTo(d, 5)).toBeGreaterThan(0);
      b.readProxy.resume();
      await expectAllDelivered(clients, ids);
      expect(b.subscriberEvents.some((e) => e.type === 'filled' && e.reason === 'gap')).toBe(true);
      expect(clients[1]!.framesOf('resync_required')).toEqual([]);
      await Promise.all(clients.map((c) => c.disconnect()));
    } finally {
      await a.stop();
      await b.stop();
    }
  });

  it('a pod stalled past outbox retention tells its clients to resync, once', async () => {
    const span = 10n;
    const d = await deployment(span);
    const a = await startPod(d, 'a', { maxLen: 10 });
    const b = await startPod(d, 'b', { relay: false });
    const maintainer = await db.createSessionClient();
    try {
      await ensurePartitionHeadroom(db.pool, {
        schema: d.schema,
        txidSpan: span,
        aheadPartitions: 6,
      });
      await grant(d, 'viewer');
      const client = await b.open('viewer');
      await client.waitFor(() => client.lastEventId !== null, 5000, 'cursor');
      b.readProxy.pause();
      for (let i = 0; i < 60; i++) {
        await ensurePartitionHeadroom(db.pool, {
          schema: d.schema,
          txidSpan: span,
          aheadPartitions: 6,
        });
        await emit(d, `old-${i}`);
      }
      // Let the leader relay everything, then drop the partitions it no longer needs.
      await sleep(300);
      const pruned = await pruneExpiredPartitions(maintainer, {
        schema: d.schema,
        safeLeaderXmin: a.relay!.lastSnapshot!.xmin,
      });
      expect(pruned.detached.length).toBeGreaterThan(0);
      // Without this, B could read the whole backlog from the stream and never need the pruned
      // rows; that is correct, but it is not the case under test.
      expect(await trimStreamTo(d, 1)).toBeGreaterThan(0);
      b.readProxy.resume();
      await client.waitFor(() => client.framesOf('resync_required').length === 1, 10_000, 'resync');
      expect(client.framesOf('resync_required')[0]!.reason).toBe('retention_expired');
      await ensurePartitionHeadroom(db.pool, {
        schema: d.schema,
        txidSpan: span,
        aheadPartitions: 6,
      });
      await emit(d, 'live-after');
      await client.waitFor(() => client.hintIds.includes('live-after'), 10_000, 'live hint');
      expect(client.framesOf('resync_required')).toHaveLength(1);
      await client.disconnect();
    } finally {
      await maintainer.end();
      await a.stop();
      await b.stop();
    }
  });

  it('Redis connections cut under every pod mid-storm: publishers retry, readers resume, nothing lost', async () => {
    const d = await deployment();
    const pods = [await startPod(d, 'a'), await startPod(d, 'b')];
    try {
      await grant(d, 'viewer');
      const clients = await Promise.all(pods.map((p) => p.open('viewer')));
      await Promise.all(
        clients.map((c) => c.waitFor(() => c.lastEventId !== null, 5000, 'cursor')),
      );
      const rand = seededRandom(6);
      let nextCut = 30;
      let cuts = 0;
      const ids = await storm(d, 'r', 300, 6, (done) => {
        if (done >= nextCut) {
          nextCut += 30;
          cuts += 1;
          for (const p of pods) {
            if (rand() < 0.7) p.writeProxy.sever();
            if (rand() < 0.7) p.readProxy.sever();
          }
        }
      });
      await expectAllDelivered(clients, ids, 20_000);
      expect(cuts).toBeGreaterThanOrEqual(8);
      // The cuts really hit: Redis writes failed and were retried, and readers reconnected.
      expect(pods.flatMap((p) => p.relayErrors).length).toBeGreaterThan(0);
      expect(
        pods.flatMap((p) => p.subscriberEvents).filter((e) => e.type === 'redis_error').length,
      ).toBeGreaterThan(0);
      await Promise.all(clients.map((c) => c.disconnect()));
    } finally {
      for (const p of pods) await p.stop();
    }
  });

  it('a revocation reaches a client on a non-leader pod before any later hint', async () => {
    const d = await deployment();
    const a = await startPod(d, 'a');
    const b = await startPod(d, 'b', { relay: false });
    try {
      await grant(d, 'mallory');
      await grant(d, 'viewer');
      const revoked = await b.open('mallory');
      const witness = await b.open('viewer');
      await Promise.all(
        [revoked, witness].map((c) => c.waitFor(() => c.lastEventId !== null, 5000, 'cursor')),
      );
      await emit(d, 'before');
      await revoked.waitFor(() => revoked.hintIds.includes('before'), 5000, 'before');
      const c = await db.pool.connect();
      try {
        // Hints in the same transaction as the revocation, and after it, must not reach mallory.
        await c.query('BEGIN');
        await emit(d, 'same-tx', c);
        await db.pool.query(`DELETE FROM "${d.schema}".memberships WHERE principal_id = 'mallory'`);
        await emitRevocation(
          c,
          { tenantId: TENANT, principalId: 'mallory', scopeKey: ws('w1') },
          { schema: d.schema },
        );
        await c.query('COMMIT');
      } finally {
        c.release();
      }
      await emit(d, 'after');
      await witness.waitFor(() => witness.hintIds.includes('after'), 5000, 'witness');
      await revoked.ended;
      expect(revoked.framesOf('revoked')).toHaveLength(1);
      expect(revoked.hintIds).not.toContain('after');
      expect(revoked.hintIds).not.toContain('same-tx');
      await witness.disconnect();
    } finally {
      await a.stop();
      await b.stop();
    }
  });

  it('an agent run across pods: tool-call writes show up live on another pod, then the cutover hands off cleanly', async () => {
    const d = await deployment();
    await db.pool.query(
      `CREATE TABLE "${d.schema}".items (id serial PRIMARY KEY, workspace_id text NOT NULL, title text NOT NULL)`,
    );
    await db.pool.query(
      `CREATE TABLE "${d.schema}".runs (id text PRIMARY KEY, status text NOT NULL, output text NOT NULL)`,
    );
    await db.pool.query(`INSERT INTO "${d.schema}".runs VALUES ('r1', 'running', '')`);
    // The app's REST API, which viewers read through, is served by pod A.
    const routes = (app: FastifyInstance) => {
      app.get(
        '/items',
        async () =>
          (
            await db.pool.query<{ id: number; title: string }>(
              `SELECT id, title FROM "${d.schema}".items ORDER BY id`,
            )
          ).rows,
      );
      app.get(
        '/runs/r1',
        async () =>
          (await db.pool.query(`SELECT status, output FROM "${d.schema}".runs WHERE id = 'r1'`))
            .rows[0],
      );
    };
    const a = await startPod(d, 'a', { routes });
    const b = await startPod(d, 'b', { relay: false });
    await grant(d, 'teammate');
    await grant(d, 'owner');

    function viewer(pod: Pod, principal: string) {
      const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
      const source = new SinvalEventSource({
        url: `${pod.base}/sinval/events`,
        scopes: [ws('w1')],
        headers: () => ({ 'x-principal': principal }),
        reconnect: { baseMs: 20, capMs: 200 },
        hiddenGraceMs: null,
        visibility: null,
        online: null,
      });
      const bridge = new SinvalQueryBridge(queryClient, { source, coalesceMs: 20, jitterMs: 30 });
      const itemsSeen: number[] = [];
      const items = new QueryObserver(queryClient, {
        queryKey: ['items'],
        meta: sinvalMeta({ scopes: [ws('w1')] }),
        queryFn: async () => (await fetch(`${a.base}/items`)).json() as Promise<{ id: number }[]>,
      });
      const unsub = items.subscribe((r) => {
        if (r.data) itemsSeen.push(r.data.length);
      });
      source.start();
      return {
        queryClient,
        source,
        bridge,
        itemsSeen,
        close: () => {
          unsub();
          bridge.dispose();
          source.close();
        },
      };
    }

    // The owner watches the run on pod B; a teammate watches the workspace on pod A.
    const owner = viewer(b, 'owner');
    const teammate = viewer(a, 'teammate');
    const run = new QueryObserver(owner.queryClient, {
      queryKey: ['run', 'r1'],
      meta: sinvalMeta({ scopes: [ws('w1')], entityId: 'r1', events: ['run.committed'] }),
      queryFn: async () =>
        (await fetch(`${a.base}/runs/r1`)).json() as Promise<{ status: string; output: string }>,
    });
    const stopRun = run.subscribe(() => undefined);
    try {
      await waitUntil(
        () => owner.source.status === 'open' && teammate.source.status === 'open',
        5000,
        () => 'streams',
      );
      await waitUntil(
        () => owner.queryClient.getQueryData(['run', 'r1']) !== undefined,
        5000,
        () => 'run',
      );
      const cutover = new SinvalCutover(owner.queryClient, owner.bridge, {
        queryKey: ['run', 'r1'],
        entityId: 'r1',
        events: ['run.committed'],
        streamDone: false,
      });
      const violations: string[] = [];
      cutover.subscribe(() => {
        const data = owner.queryClient.getQueryData<{ status: string }>(['run', 'r1']);
        if (!cutover.getSnapshot().showStream && data?.status !== 'completed') {
          violations.push(`stream hidden while the run is ${data?.status}`);
        }
      });

      // The agent's tool calls write items while the run is still streaming tokens.
      for (let i = 1; i <= 3; i++) {
        const c = await db.pool.connect();
        try {
          await c.query('BEGIN');
          const id = (
            await c.query<{ id: number }>(
              `INSERT INTO "${d.schema}".items (workspace_id, title) VALUES ('w1', $1) RETURNING id`,
              [`tool-${i}`],
            )
          ).rows[0]!.id;
          await emit(d, String(id), c);
          await c.query('COMMIT');
        } finally {
          c.release();
        }
        // Both viewers see each tool write live, on either pod, before the run commits.
        for (const v of [owner, teammate]) {
          await waitUntil(
            () => (v.queryClient.getQueryData<unknown[]>(['items'])?.length ?? 0) === i,
            5000,
            () => `item ${i}`,
          );
        }
        expect(cutover.getSnapshot().showStream).toBe(true);
      }

      cutover.setStreamDone(true);
      const c = await db.pool.connect();
      try {
        await c.query('BEGIN');
        await c.query(
          `UPDATE "${d.schema}".runs SET status = 'completed', output = 'done' WHERE id = 'r1'`,
        );
        await emitHint(
          c,
          contract,
          'run.committed',
          { tenantId: TENANT, scope: { workspaceId: 'w1' }, entityId: 'r1' },
          { schema: d.schema },
        );
        await c.query('COMMIT');
      } finally {
        c.release();
      }
      await waitUntil(
        () => cutover.getSnapshot().phase === 'handed_off',
        5000,
        () => 'handoff',
      );
      expect(owner.queryClient.getQueryData(['run', 'r1'])).toEqual({
        status: 'completed',
        output: 'done',
      });
      expect(violations).toEqual([]);
      // No item ever disappeared or doubled on either viewer.
      for (const v of [owner, teammate]) {
        expect(v.itemsSeen.every((n, i) => i === 0 || n >= v.itemsSeen[i - 1]!)).toBe(true);
        expect(v.queryClient.getQueryData<unknown[]>(['items'])).toHaveLength(3);
      }
      cutover.dispose();
    } finally {
      stopRun();
      owner.close();
      teammate.close();
      await a.stop();
      await b.stop();
    }
  });
});
