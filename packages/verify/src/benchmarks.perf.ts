/**
 * Benchmarks for benchmarks/v1-results.md. Run with `pnpm bench` (SINVAL_TEST_DATABASE_URL and
 * SINVAL_TEST_REDIS_URL as for the integration suite). Writes
 * benchmarks/results/<SINVAL_BENCH_LABEL or "local">.json and prints a summary.
 *
 * These measure this implementation on whatever machine runs them; they are not a capacity
 * claim. See ADR-008 for the methodology and what each number does and does not mean.
 */
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import Fastify from 'fastify';
import { Redis } from 'ioredis';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { z } from 'zod';
import { SinvalRedisPublisher, SinvalRedisSubscriber } from '@sinvaljs/broker-redis';
import { defineSinvalContract, encodeScopeKey } from '@sinvaljs/core';
import { sinvalFastify } from '@sinvaljs/fastify';
import {
  SinvalPgRelay,
  emitHint,
  ensurePartitionHeadroom,
  ensureSinvalSchema,
  listOutboxPartitions,
  pruneExpiredPartitions,
  type SinvalTick,
  type SinvalWakeupMode,
} from '@sinvaljs/pg';
import { SinvalHub } from '@sinvaljs/server';
import type { Client } from 'pg';
import { SseTestClient } from './sse-client.js';
import { startTestPostgres, type TestPostgresHarness } from './test-db.js';
import { startTestRedis, type TestRedis } from './test-redis.js';

const contract = defineSinvalContract({
  scopes: { workspace: z.object({ workspaceId: z.string().min(1) }) },
  events: { 'item.changed': { scope: 'workspace', hasEntityId: true } },
});
const SCOPE = encodeScopeKey('workspace', { workspaceId: 'w1' });
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const results: Record<string, unknown> = {};

interface Dist {
  n: number;
  p50: number;
  p95: number;
  p99: number;
  max: number;
  mean: number;
}
function dist(xs: number[]): Dist {
  const s = [...xs].sort((a, b) => a - b);
  const q = (p: number) => s[Math.min(s.length - 1, Math.floor(p * s.length))] ?? NaN;
  const r = (v: number) => Math.round(v * 10) / 10;
  return {
    n: s.length,
    p50: r(q(0.5)),
    p95: r(q(0.95)),
    p99: r(q(0.99)),
    max: r(s.at(-1) ?? NaN),
    mean: r(s.reduce((a, b) => a + b, 0) / Math.max(1, s.length)),
  };
}

/**
 * Each configuration runs this many times (fresh schema each time). One run on shared hardware
 * is not enough to tell a real difference from noise: in an earlier single-run report, two
 * identical configurations differed by 35% in commit rate.
 */
const REPEATS = Math.max(1, Number.parseInt(process.env.SINVAL_BENCH_REPEATS ?? '5', 10));

/** Alternate the order of configurations between runs, so drift doesn't favor one of them. */
function inRunOrder<T>(items: readonly T[], run: number): T[] {
  return run % 2 === 0 ? [...items] : [...items].reverse();
}

interface Spread {
  median: number;
  min: number;
  max: number;
}
/**
 * The same shape as one run's record, with every number replaced by its median and range across
 * runs. Non-numeric values are taken from the first run.
 */
function summarizeRuns(runs: readonly unknown[]): unknown {
  const first = runs[0];
  if (typeof first === 'number') {
    const s = (runs as number[]).slice().sort((a, b) => a - b);
    const mid = Math.floor(s.length / 2);
    const median = s.length % 2 === 1 ? s[mid]! : (s[mid - 1]! + s[mid]!) / 2;
    const r = (v: number) => Math.round(v * 10) / 10;
    return { median: r(median), min: r(s[0]!), max: r(s.at(-1)!) } satisfies Spread;
  }
  if (typeof first === 'object' && first !== null) {
    return Object.fromEntries(
      Object.keys(first).map((key) => [
        key,
        summarizeRuns(runs.map((run) => (run as Record<string, unknown>)[key])),
      ]),
    );
  }
  return first;
}

describe('sinval benchmarks', () => {
  let db: TestPostgresHarness;
  let redis: TestRedis;

  beforeAll(async () => {
    db = await startTestPostgres();
    redis = await startTestRedis();
    const pgVersion = (
      await db.pool.query<{ v: string }>("SELECT current_setting('server_version') AS v")
    ).rows[0]!.v;
    results.environment = {
      label: process.env.SINVAL_BENCH_LABEL ?? 'local',
      date: new Date().toISOString(),
      node: process.version,
      platform: `${os.platform()} ${os.arch()}`,
      cpus: `${os.cpus().length} x ${os.cpus()[0]?.model ?? 'unknown'}`,
      memoryGiB: Math.round(os.totalmem() / 2 ** 30),
      postgres: pgVersion,
      postgresSource: process.env.SINVAL_TEST_DATABASE_URL ? 'external' : 'embedded',
      redis: redis.kind,
      repeats: REPEATS,
    };
  });

  afterAll(async () => {
    const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../../..');
    const out = path.join(root, 'benchmarks', 'results');
    await fs.mkdir(out, { recursive: true });
    const label = process.env.SINVAL_BENCH_LABEL ?? 'local';
    await fs.writeFile(path.join(out, `${label}.json`), JSON.stringify(results, null, 2) + '\n');
    console.log(JSON.stringify(results, null, 2));
    await redis.stop();
    await db.stop();
  });

  interface Rig {
    readonly schema: string;
    readonly clients: SseTestClient[];
    readonly relayQueries: () => number;
    readonly published: () => number;
    stop(): Promise<void>;
  }

  /**
   * `single`: one process, relay feeding its hub directly. `redis`: two pods, the leader's relay
   * publishing to Redis and each pod reading it. Clients are spread over the pods.
   */
  async function rig(
    topology: 'single' | 'redis',
    wakeup: SinvalWakeupMode,
    clientsPerPod: number,
  ): Promise<Rig> {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema });
    const streamKey = `bench:${schema}`;
    let relayQueries = 0;
    const sessions: Client[] = [];
    const stops: (() => Promise<void>)[] = [];
    const clients: SseTestClient[] = [];
    const publishers: SinvalRedisPublisher[] = [];
    const pods = topology === 'single' ? 1 : 2;
    const lockKey = BigInt(Math.floor(Math.random() * 2 ** 40)) + 1n;

    for (let i = 0; i < pods; i++) {
      const hub = new SinvalHub({
        executor: db.pool,
        schema,
        authorizeScopes: (_p, requested) => requested,
      });
      let onTick: (t: SinvalTick) => Promise<void> | void = (t) => {
        hub.onTick(t);
      };
      let subscriber: SinvalRedisSubscriber | null = null;
      const conns: Redis[] = [];
      if (topology === 'redis') {
        const read = new Redis({ host: redis.host, port: redis.port });
        const write = new Redis({ host: redis.host, port: redis.port });
        conns.push(read, write);
        subscriber = new SinvalRedisSubscriber({
          redis: read,
          executor: db.pool,
          schema,
          streamKey,
          onTick: (t) => {
            hub.onTick(t);
          },
        });
        await subscriber.start();
        const publisher = new SinvalRedisPublisher({ redis: write, streamKey });
        publishers.push(publisher);
        onTick = publisher.publish;
      }
      const relay = new SinvalPgRelay({
        connect: async () => {
          const c = await db.createSessionClient();
          const query = c.query.bind(c) as (...a: unknown[]) => unknown;
          (c as unknown as { query: (...a: unknown[]) => unknown }).query = (...a: unknown[]) => {
            relayQueries += 1;
            return query(...a);
          };
          sessions.push(c);
          return c;
        },
        schema,
        wakeup,
        advisoryLockKey: lockKey,
        maintenanceIntervalMs: null,
        onTick,
      });
      await relay.start();
      const app = Fastify({ logger: false });
      await app.register(sinvalFastify, {
        hub,
        getPrincipal: () => ({ tenantId: 't', principalId: 'p' }),
      });
      const base = await app.listen({ port: 0, host: '127.0.0.1' });
      for (let c = 0; c < clientsPerPod; c++) {
        clients.push(
          await SseTestClient.open(`${base}/sinval/events?scope=${encodeURIComponent(SCOPE)}`),
        );
      }
      stops.push(async () => {
        await relay.stop();
        await subscriber?.stop();
        hub.close();
        await app.close();
        for (const c of conns) c.disconnect();
      });
    }
    for (const c of clients) await c.waitFor(() => c.lastEventId !== null, 10_000, 'cursor');
    // Let the relays settle (leader elected, first ticks published).
    await sleep(500);
    return {
      schema,
      clients,
      relayQueries: () => relayQueries,
      published: () => publishers.reduce((a, p) => a + p.published, 0),
      stop: async () => {
        for (const c of clients) await c.disconnect();
        for (const s of stops) await s();
        for (const s of sessions) await s.end().catch(() => undefined);
      },
    };
  }

  /** Commit hints and measure commit-acknowledged -> received, per client and hint. */
  async function latency(
    r: Rig,
    wakeup: SinvalWakeupMode,
    pattern: { writers: number; count: number; gapMs: number },
    run: string,
  ) {
    const committedAt = new Map<string, number>();
    let next = 0;
    const started = performance.now();
    const worker = async () => {
      while (next < pattern.count) {
        const id = `${run}-${next++}`;
        const c = await db.pool.connect();
        try {
          await c.query('BEGIN');
          await emitHint(
            c,
            contract,
            'item.changed',
            { tenantId: 't', scope: { workspaceId: 'w1' }, entityId: id },
            { schema: r.schema, wakeup },
          );
          await c.query('COMMIT');
          committedAt.set(id, performance.now());
        } finally {
          c.release();
        }
        if (pattern.gapMs > 0) await sleep(pattern.gapMs);
      }
    };
    await Promise.all(Array.from({ length: pattern.writers }, worker));
    const writeSeconds = (performance.now() - started) / 1000;
    const deadline = Date.now() + 30_000;
    const ofRun = (c: SseTestClient) => c.hintIds.filter((id) => id.startsWith(`${run}-`)).length;
    while (r.clients.some((c) => ofRun(c) < pattern.count) && Date.now() < deadline) {
      await sleep(20);
    }
    const samples: number[] = [];
    let lost = 0;
    for (const c of r.clients) {
      const seen = new Map<string, number>();
      c.frames.forEach((f, i) => {
        if (f.kind === 'hint' && f.hint.entityId !== null && !seen.has(f.hint.entityId)) {
          seen.set(f.hint.entityId, c.receivedAt[i]!);
        }
      });
      for (const [id, at] of committedAt) {
        const got = seen.get(id);
        if (got === undefined) lost += 1;
        else samples.push(got - at);
      }
    }
    expect(lost).toBe(0);
    expect(samples.length).toBe(committedAt.size * r.clients.length);
    return {
      latencyMs: dist(samples),
      committedPerSecond: Math.round(pattern.count / writeSeconds),
      lost,
    };
  }

  /** `{ runs, summary }` for each configuration, from per-run records keyed by configuration. */
  function report<K extends string>(runs: Record<K, unknown[]>): Record<K, unknown> {
    return Object.fromEntries(
      Object.entries<unknown[]>(runs).map(([k, rs]) => [
        k,
        { summary: summarizeRuns(rs), runs: rs },
      ]),
    ) as Record<K, unknown>;
  }

  it('wakeup: poll vs notify, latency and idle cost (single process)', async () => {
    const runs: Record<SinvalWakeupMode, unknown[]> = { poll: [], notify: [] };
    for (let run = 0; run < REPEATS; run++) {
      for (const wakeup of inRunOrder(['poll', 'notify'] as const, run)) {
        const r = await rig('single', wakeup, 4);
        try {
          const q0 = r.relayQueries();
          await sleep(5000);
          const idleQueriesPerSecond = Math.round(((r.relayQueries() - q0) / 5) * 10) / 10;
          const sparse = await latency(
            r,
            wakeup,
            { writers: 1, count: 100, gapMs: 100 },
            `sparse${run}`,
          );
          const busy = await latency(
            r,
            wakeup,
            { writers: 8, count: 2000, gapMs: 0 },
            `busy${run}`,
          );
          runs[wakeup].push({ idleQueriesPerSecond, sparse, busy });
        } finally {
          await r.stop();
        }
      }
    }
    results.wakeup = report(runs);
  });

  it('fan-out: one process vs two pods through Redis', async () => {
    const runs: Record<'single' | 'redis', unknown[]> = { single: [], redis: [] };
    for (let run = 0; run < REPEATS; run++) {
      for (const topology of inRunOrder(['single', 'redis'] as const, run)) {
        const r = await rig(topology, 'poll', topology === 'single' ? 4 : 2);
        try {
          const p0 = r.published();
          await sleep(5000);
          const idleEntriesPerSecond = Math.round(((r.published() - p0) / 5) * 10) / 10;
          const sparse = await latency(
            r,
            'poll',
            { writers: 1, count: 100, gapMs: 100 },
            `sparse${run}`,
          );
          const busy = await latency(
            r,
            'poll',
            { writers: 8, count: 2000, gapMs: 0 },
            `busy${run}`,
          );
          runs[topology].push({
            ...(topology === 'redis' ? { idleEntriesPerSecond } : {}),
            sparse,
            busy,
          });
        } finally {
          await r.stop();
        }
      }
    }
    results.fanout = report(runs);
  });

  it('sql emit: sinval_emit_hint vs emitHint, and a bulk UPDATE through sinval_hint_on_change', async () => {
    const runs: unknown[] = [];
    for (let run = 0; run < REPEATS; run++) runs.push(await sqlEmitOnce());
    results.sqlEmit = { summary: summarizeRuns(runs), runs };
  });

  async function sqlEmitOnce(): Promise<unknown> {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema });
    const calls = 500;
    const client = await db.pool.connect();
    try {
      // Per-call cost inside one transaction, so commit cost doesn't dominate.
      const time = async (emit: (i: number) => Promise<unknown>) => {
        await client.query('BEGIN');
        const t0 = performance.now();
        for (let i = 0; i < calls; i++) await emit(i);
        const ms = performance.now() - t0;
        await client.query('COMMIT');
        return Math.round((ms / calls) * 1000) / 1000;
      };
      const tsMsPerCall = await time((i) =>
        emitHint(
          client,
          contract,
          'item.changed',
          { tenantId: 't', scope: { workspaceId: 'w1' }, entityId: String(i) },
          { schema },
        ),
      );
      const sqlMsPerCall = await time((i) =>
        client.query(
          `SELECT "${schema}".sinval_emit_hint('t', 'workspace', '{"workspaceId": "w1"}', 'item.changed', $1)`,
          [String(i)],
        ),
      );

      // A bulk UPDATE: one hint per row with the trigger, which is the documented cost.
      const rows = 10_000;
      await client.query(
        `CREATE TABLE "${schema}".items (id int PRIMARY KEY, tenant_id text, workspace_id text, n int);
         INSERT INTO "${schema}".items SELECT g, 't', 'w1', 0 FROM generate_series(1, ${rows}) g`,
      );
      const bulk = async () => {
        const t0 = performance.now();
        await client.query(`UPDATE "${schema}".items SET n = n + 1`);
        return Math.round(performance.now() - t0);
      };
      const outboxRows = async () =>
        Number(
          (
            await client.query<{ n: string }>(
              `SELECT count(*)::text AS n FROM "${schema}".sinval_outbox`,
            )
          ).rows[0]!.n,
        );
      const updateMsWithoutTrigger = await bulk();
      const before = await outboxRows();
      await client.query(
        `SELECT "${schema}".sinval_hint_on_change('"${schema}".items', 'tenant_id', 'workspace',
           '{"workspaceId": "workspace_id"}', 'item.changed', 'id')`,
      );
      const updateMsWithTrigger = await bulk();
      const hintsFromBulkUpdate = (await outboxRows()) - before;
      expect(hintsFromBulkUpdate).toBe(rows);
      return {
        tsMsPerCall,
        sqlMsPerCall,
        bulkUpdateRows: rows,
        updateMsWithoutTrigger,
        updateMsWithTrigger,
        hintsFromBulkUpdate,
      };
    } finally {
      client.release();
    }
  }

  it('retention: dropping partitions vs DELETE on a plain table', async () => {
    const runs: unknown[] = [];
    for (let run = 0; run < REPEATS; run++) runs.push(await retentionOnce());
    results.retention = { summary: summarizeRuns(runs), runs };
  });

  async function retentionOnce(): Promise<unknown> {
    const span = 200n;
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan: span, aheadPartitions: 40 });
    await db.pool.query(
      `CREATE TABLE "${schema}".plain_outbox (LIKE "${schema}".sinval_outbox INCLUDING DEFAULTS)`,
    );
    await db.pool.query(
      `CREATE INDEX ON "${schema}".plain_outbox (tenant_id, scope_key, txid, seq)`,
    );
    const transactions = 1500;
    const rowsPerTx = 40;
    // The plain table's seq is not an identity; give it one by default.
    await db.pool.query(
      `CREATE SEQUENCE "${schema}".plain_seq; ALTER TABLE "${schema}".plain_outbox ALTER COLUMN seq SET DEFAULT nextval('"${schema}".plain_seq')`,
    );
    for (let t = 0; t < transactions; t++) {
      if (t % 100 === 0) {
        await ensurePartitionHeadroom(db.pool, { schema, txidSpan: span, aheadPartitions: 40 });
      }
      for (const table of ['sinval_outbox', 'plain_outbox']) {
        await db.pool.query(
          `INSERT INTO "${schema}"."${table}" (tenant_id, scope_key, event_type, entity_id)
           SELECT 't', $1, 'item.changed', g::text FROM generate_series(1, $2) g`,
          [SCOPE, rowsPerTx],
        );
      }
    }
    const size = async (sql: string) =>
      Number((await db.pool.query<{ b: string }>(sql)).rows[0]!.b);
    const partitionedBytes = () =>
      size(
        `SELECT coalesce(sum(pg_total_relation_size(c.oid)), 0)::text AS b
         FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid
         WHERE i.inhparent = '"${schema}".sinval_outbox'::regclass`,
      );
    const plainBytes = () =>
      size(`SELECT pg_total_relation_size('"${schema}".plain_outbox')::text AS b`);

    const cutoff = (
      await db.pool.query<{ x: string }>(
        'SELECT pg_snapshot_xmin(pg_current_snapshot())::text AS x',
      )
    ).rows[0]!.x;
    const before = { partitioned: await partitionedBytes(), plain: await plainBytes() };
    const partitionsBefore = (await listOutboxPartitions(db.pool, schema)).length;

    const maintainer = await db.createSessionClient();
    let t0 = performance.now();
    const pruned = await pruneExpiredPartitions(maintainer, {
      schema,
      safeLeaderXmin: BigInt(cutoff),
    });
    const pruneMs = performance.now() - t0;
    await maintainer.end();

    // One session for the DELETE, so its statistics can be flushed before they are read.
    const deleter = await db.createSessionClient();
    t0 = performance.now();
    const deleted = await deleter.query(
      `DELETE FROM "${schema}".plain_outbox WHERE txid < $1::xid8`,
      [cutoff],
    );
    const deleteMs = performance.now() - t0;
    const versionNum = Number(
      (await deleter.query<{ v: string }>("SELECT current_setting('server_version_num') AS v"))
        .rows[0]!.v,
    );
    if (versionNum >= 150000) {
      await deleter.query('SELECT pg_stat_force_next_flush()');
      await deleter.query('SELECT 1');
    } else {
      await sleep(1500); // PostgreSQL 14's statistics collector reports asynchronously.
    }
    await deleter.end();
    await sleep(200);
    const dead = async () =>
      Number(
        (
          await db.pool.query<{ d: string }>(
            `SELECT n_dead_tup::text AS d FROM pg_stat_user_tables
             WHERE schemaname = $1 AND relname = 'plain_outbox'`,
            [schema],
          )
        ).rows[0]?.d ?? '0',
      );
    const deadAfterDelete = await dead();
    const plainAfterDelete = await plainBytes();
    t0 = performance.now();
    await db.pool.query(`VACUUM "${schema}".plain_outbox`);
    const vacuumMs = performance.now() - t0;

    return {
      rows: transactions * rowsPerTx,
      transactions,
      txidSpan: Number(span),
      partitioned: {
        partitionsBefore,
        partitionsDropped: pruned.detached.length,
        bytesBefore: before.partitioned,
        bytesAfter: await partitionedBytes(),
        pruneMs: Math.round(pruneMs),
      },
      plainDelete: {
        rowsDeleted: deleted.rowCount,
        bytesBefore: before.plain,
        bytesAfterDelete: plainAfterDelete,
        deadTuplesAfterDelete: deadAfterDelete,
        deleteMs: Math.round(deleteMs),
        vacuumMs: Math.round(vacuumMs),
        bytesAfterVacuum: await plainBytes(),
      },
    };
  }
});
