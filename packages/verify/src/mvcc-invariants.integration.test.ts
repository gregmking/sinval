import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  decodeCursor,
  defineSinvalContract,
  encodeCursor,
  type PgSnapshot,
  type SinvalOutboxRow,
} from '@sinval/core';
import {
  SinvalPgRelay,
  assertNonBypassRlsRole,
  emitHint,
  ensurePartitionHeadroom,
  ensureSinvalSchema,
  getCurrentSnapshot,
  listOutboxPartitions,
  pruneExpiredPartitions,
  replayFromCursor,
  withTenantTransaction,
} from '@sinval/pg';
import { Pool } from 'pg';
import { startTestPostgres, type TestPostgresHarness } from './test-db.js';

const contract = defineSinvalContract({
  scopes: {
    workspace: z.object({ workspaceId: z.string().min(1) }),
  },
  events: {
    'item.changed': { scope: 'workspace', hasEntityId: true },
  },
});

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('Real PostgreSQL MVCC, retention, and RLS invariants', () => {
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

  it('Counterexample 1: proves a naive BIGSERIAL poller silently drops out-of-order MVCC commits', async () => {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan: 1000n });

    // T1 allocates lower seq first, then sleeps before COMMIT.
    // T2 allocates higher seq second and commits immediately.
    const t1Client = await db.pool.connect();
    const t2Client = await db.pool.connect();

    let t1Seq: bigint;
    let t2Seq: bigint;
    const naiveSeen = new Set<bigint>();
    let naiveCursor = 0n;

    try {
      await t1Client.query('BEGIN');
      const r1 = await emitHint(
        t1Client,
        contract,
        'item.changed',
        { tenantId: 't-a', scope: { workspaceId: 'ws-1' }, entityId: 'e-1' },
        { schema },
      );
      t1Seq = r1.seq;

      await t2Client.query('BEGIN');
      const r2 = await emitHint(
        t2Client,
        contract,
        'item.changed',
        { tenantId: 't-a', scope: { workspaceId: 'ws-1' }, entityId: 'e-2' },
        { schema },
      );
      t2Seq = r2.seq;
      await t2Client.query('COMMIT');

      // Naive poller runs while T1 is still uncommitted: sees T2 and advances cursor past T1!
      const poll1 = await db.pool.query<{ seq: string }>(
        `SELECT seq::text AS seq FROM "${schema}"."sinval_outbox" WHERE seq > $1 ORDER BY seq ASC`,
        [naiveCursor.toString()],
      );
      for (const row of poll1.rows) {
        const s = BigInt(row.seq);
        naiveSeen.add(s);
        naiveCursor = s;
      }

      // Now T1 commits!
      await t1Client.query('COMMIT');

      // Naive poller runs again: T1's seq < naiveCursor, so T1 is permanently skipped!
      const poll2 = await db.pool.query<{ seq: string }>(
        `SELECT seq::text AS seq FROM "${schema}"."sinval_outbox" WHERE seq > $1 ORDER BY seq ASC`,
        [naiveCursor.toString()],
      );
      for (const row of poll2.rows) {
        const s = BigInt(row.seq);
        naiveSeen.add(s);
        naiveCursor = s;
      }

      expect(t1Seq).toBeLessThan(t2Seq);
      expect(naiveSeen.has(t2Seq)).toBe(true);
      expect(naiveSeen.has(t1Seq)).toBe(false); // Counterexample confirmed: T1 was lost!
    } finally {
      t1Client.release();
      t2Client.release();
    }
  });

  it('Counterexample 2: proves naive Last-Event-ID=lastSeq reconnect loses lower-xid8 commits, while sinval snapshot cursor catches them', async () => {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan: 1000n });

    const t1Client = await db.pool.connect();
    const t2Client = await db.pool.connect();
    const relayClient = await db.createSessionClient();

    const relayDelivered: SinvalOutboxRow[] = [];
    let cursorAtT2 = '';

    try {
      const relay = new SinvalPgRelay({
        sessionClient: relayClient,
        schema,
        useAdvisoryLock: false,
        onTick: (tick) => {
          relayDelivered.push(...tick.rows);
          cursorAtT2 = encodeCursor(tick.curSnapshot);
        },
      });
      await relay.initializeCursor();

      // T1 starts and emits, stays open.
      await t1Client.query('BEGIN');
      const r1 = await emitHint(
        t1Client,
        contract,
        'item.changed',
        { tenantId: 't-a', scope: { workspaceId: 'ws-1' }, entityId: 'slow-tx' },
        { schema },
      );

      // T2 starts, emits, and commits.
      await t2Client.query('BEGIN');
      const r2 = await emitHint(
        t2Client,
        contract,
        'item.changed',
        { tenantId: 't-a', scope: { workspaceId: 'ws-1' }, entityId: 'fast-tx' },
        { schema },
      );
      await t2Client.query('COMMIT');

      // Relay ticks: delivers T2 immediately, emits v1 snapshot cursor (with T1 in xip!).
      await relay.tickOnce();
      expect(relayDelivered.map((r) => r.entityId)).toEqual(['fast-tx']);
      expect(cursorAtT2.startsWith('v1:')).toBe(true);

      // Client disconnects here; T1 commits while client is offline.
      await t1Client.query('COMMIT');

      // Naive reconnect using `WHERE seq > r2.seq` misses T1!
      const naiveReplay = await db.pool.query<{ entity_id: string }>(
        `SELECT entity_id FROM "${schema}"."sinval_outbox" WHERE seq > $1 ORDER BY seq ASC`,
        [r2.seq.toString()],
      );
      expect(naiveReplay.rows.map((r) => r.entity_id)).not.toContain('slow-tx');

      // sinval reconnect using the v1 snapshot cursor catches T1 cleanly with zero duplicates!
      const sinvalReplay = await replayFromCursor(db.pool, decodeCursor(cursorAtT2), {
        schema,
        tenantId: 't-a',
      });
      expect(sinvalReplay.kind).toBe('events');
      if (sinvalReplay.kind === 'events') {
        expect(sinvalReplay.rows.map((r) => r.entityId)).toEqual(['slow-tx']);
        expect(sinvalReplay.rows[0]!.txid).toBe(r1.txid);
      }

      // Also verify compact v1x:<xmin> fallback cursor never misses T1 (at-least-once safe).
      const snapAtT2 = decodeCursor(cursorAtT2);
      expect(snapAtT2.kind).toBe('v1');
      if (snapAtT2.kind === 'v1') {
        const v1xCursor = encodeCursor(snapAtT2.snapshot, 1); // force v1x fallback
        expect(v1xCursor.startsWith('v1x:')).toBe(true);
        const v1xReplay = await replayFromCursor(db.pool, decodeCursor(v1xCursor), {
          schema,
          tenantId: 't-a',
        });
        expect(v1xReplay.kind).toBe('events');
        if (v1xReplay.kind === 'events') {
          expect(v1xReplay.rows.map((r) => r.entityId)).toContain('slow-tx');
        }
      }
    } finally {
      t1Client.release();
      t2Client.release();
      await relayClient.end();
    }
  });

  it('Counterexample 3: proves global outbox seq is NOT in commit order while per-entity version IS strictly monotonic', async () => {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan: 1000n });

    await db.pool.query(`
      CREATE TABLE "${schema}"."items" (
        id TEXT PRIMARY KEY,
        label TEXT NOT NULL,
        version INT NOT NULL DEFAULT 0
      )
    `);
    await db.pool.query(
      `INSERT INTO "${schema}"."items" (id, label, version) VALUES ('item-1', 'init', 0)`,
    );

    const t1 = await db.pool.connect();
    const t2 = await db.pool.connect();
    try {
      // T1 allocates lower global seq first (before taking row lock on item-1)
      await t1.query('BEGIN');
      const emit1 = await emitHint(
        t1,
        contract,
        'item.changed',
        { tenantId: 't-a', scope: { workspaceId: 'ws-1' }, entityId: 'item-1' },
        { schema },
      );

      // T2 allocates higher global seq, updates item-1, and commits FIRST.
      await t2.query('BEGIN');
      const emit2 = await emitHint(
        t2,
        contract,
        'item.changed',
        { tenantId: 't-a', scope: { workspaceId: 'ws-1' }, entityId: 'item-1' },
        { schema },
      );
      const res2 = await t2.query<{ label: string; version: number }>(
        `UPDATE "${schema}"."items" SET label = 'from-t2', version = version + 1 WHERE id = 'item-1' RETURNING label, version`,
      );
      await t2.query('COMMIT');

      // T1 now updates item-1 and commits SECOND (so T1's state is strictly newer!).
      const res1 = await t1.query<{ label: string; version: number }>(
        `UPDATE "${schema}"."items" SET label = 'from-t1', version = version + 1 WHERE id = 'item-1' RETURNING label, version`,
      );
      await t1.query('COMMIT');

      // Global seq order is INVERTED relative to commit order:
      expect(emit1.seq).toBeLessThan(emit2.seq);
      // Per-entity version order matches commit order strictly:
      expect(res2.rows[0]!.version).toBe(1);
      expect(res1.rows[0]!.version).toBe(2);
      expect(res1.rows[0]!.label).toBe('from-t1');
    } finally {
      t1.release();
      t2.release();
    }
  });

  it('Invariant I-1: delivers 100% of committed events with 0 duplicates and 0 aborts under 30 concurrent interleaved writers (poll and notify modes)', async () => {
    for (const wakeup of ['poll', 'notify'] as const) {
      const schema = await db.createIsolatedSchema();
      await ensureSinvalSchema(db.pool, { schema, txidSpan: 500n });

      const relayClient = await db.createSessionClient();
      const deliveredIds: string[] = [];
      const deliveredSet = new Set<string>();
      let duplicateCount = 0;

      const relay = new SinvalPgRelay({
        sessionClient: relayClient,
        schema,
        wakeup,
        minPollMs: 10,
        maxPollMs: 30,
        useAdvisoryLock: true,
        onTick: (tick) => {
          for (const row of tick.rows) {
            const id = row.entityId!;
            if (deliveredSet.has(id)) {
              duplicateCount += 1;
            }
            deliveredSet.add(id);
            deliveredIds.push(id);
          }
        },
      });

      await relay.initializeCursor();
      await relay.start();

      const committedIds = new Set<string>();
      const abortedIds = new Set<string>();

      try {
        const writers = Array.from({ length: 30 }, async (_, idx) => {
          const client = await db.pool.connect();
          const entityId = `w-${wakeup}-${idx}`;
          const shouldAbort = idx % 6 === 0;
          // Deterministic staggered delays force heavy commit-order inversion
          const delayMs = ((idx * 37) % 13) * 15;
          try {
            await client.query('BEGIN');
            await emitHint(
              client,
              contract,
              'item.changed',
              { tenantId: 't-a', scope: { workspaceId: 'ws-1' }, entityId },
              { schema, wakeup },
            );
            await sleep(delayMs);
            if (shouldAbort) {
              await client.query('ROLLBACK');
              abortedIds.add(entityId);
            } else {
              await client.query('COMMIT');
              committedIds.add(entityId);
            }
          } finally {
            client.release();
          }
        });

        await Promise.all(writers);
        // Allow relay loop to catch up, then run one final explicit drain tick
        await sleep(80);
        await relay.stop();
        await relay.tickOnce();

        expect(duplicateCount).toBe(0);
        expect(deliveredIds.length).toBe(committedIds.size);
        for (const id of committedIds) {
          expect(deliveredSet.has(id)).toBe(true);
        }
        for (const id of abortedIds) {
          expect(deliveredSet.has(id)).toBe(false);
        }
      } finally {
        await relay.stop();
        await relayClient.end();
      }
    }
  });

  it('Invariant I-2: stays live under a stalled cluster xmin, refuses unsafe drops, and runs non-blocking DETACH CONCURRENTLY + resync_required once safe', async () => {
    const schema = await db.createIsolatedSchema();
    // Small xid8 span so 40 transactions cross multiple partition boundaries!
    await ensureSinvalSchema(db.pool, { schema, txidSpan: 15n, aheadPartitions: 6 });

    await db.pool.query(`CREATE TABLE "${schema}"."unrelated_stall" (id INT PRIMARY KEY)`);

    const stallClient = await db.pool.connect();
    const relayClient = await db.createSessionClient();
    const maintainerClient = await db.createSessionClient();

    const delivered: string[] = [];
    let oldClientSnap: PgSnapshot;

    try {
      const relay = new SinvalPgRelay({
        sessionClient: relayClient,
        schema,
        useAdvisoryLock: false,
        onTick: (tick) => {
          for (const row of tick.rows) {
            if (row.entityId) delivered.push(row.entityId);
          }
        },
      });
      oldClientSnap = await relay.initializeCursor();

      // 1. Hold open an unrelated write transaction -> stalls pg_snapshot_xmin!
      await stallClient.query('BEGIN');
      await stallClient.query(`INSERT INTO "${schema}"."unrelated_stall" (id) VALUES (1)`);
      const stalledSnap = await getCurrentSnapshot(db.pool);
      expect(stalledSnap.xip.length).toBeGreaterThanOrEqual(1);

      // 2. Emit & commit 25 outbox events across partition boundaries while xmin is stalled!
      for (let i = 0; i < 25; i++) {
        await ensurePartitionHeadroom(db.pool, { schema, txidSpan: 15n, aheadPartitions: 6 });
        await emitHint(
          db.pool,
          contract,
          'item.changed',
          { tenantId: 't-a', scope: { workspaceId: 'ws-1' }, entityId: `while-stalled-${i}` },
          { schema },
        );
        await relay.tickOnce();
      }

      // All 25 committed rows were delivered IMMEDIATELY despite stalled xmin!
      expect(delivered).toHaveLength(25);

      // 3. Pruning while stalled must NEVER detach a partition covering the stalled xmin!
      const partsBeforeStallPrune = await listOutboxPartitions(db.pool, schema);
      const stallPrune = await pruneExpiredPartitions(maintainerClient, {
        schema,
        retainMinTxids: 0n,
      });
      const remainingAfterStallPrune = await listOutboxPartitions(db.pool, schema);
      const stalledTxid = stalledSnap.xmin;
      expect(
        remainingAfterStallPrune.some((p) => p.loTxid <= stalledTxid && stalledTxid < p.hiTxid),
      ).toBe(true);
      expect(stallPrune.minRetainedTxid).toBeLessThanOrEqual(stalledTxid);
      expect(partsBeforeStallPrune.length).toBeGreaterThanOrEqual(remainingAfterStallPrune.length);

      // 4. Commit the stalled transaction and advance past a partition boundary.
      await stallClient.query('COMMIT');
      for (let i = 0; i < 20; i++) {
        await ensurePartitionHeadroom(db.pool, { schema, txidSpan: 15n, aheadPartitions: 6 });
        await emitHint(
          db.pool,
          contract,
          'item.changed',
          { tenantId: 't-a', scope: { workspaceId: 'ws-1' }, entityId: `post-stall-${i}` },
          { schema },
        );
      }
      await relay.tickOnce();

      // 5. Now pruneExpiredPartitions runs DETACH CONCURRENTLY + DROP TABLE cleanly!
      const postPrune = await pruneExpiredPartitions(maintainerClient, {
        schema,
        retainMinTxids: 0n,
        lockTimeoutMs: 2000,
      });
      expect(postPrune.detached.length).toBeGreaterThanOrEqual(1);
      expect(postPrune.minRetainedTxid).toBeGreaterThan(oldClientSnap.xmin);

      // 6. Reconnecting with the expired cursor deterministically returns resync_required!
      const replay = await replayFromCursor(
        db.pool,
        { kind: 'v1', snapshot: oldClientSnap },
        { schema, tenantId: 't-a' },
      );
      expect(replay.kind).toBe('resync_required');
      if (replay.kind === 'resync_required') {
        expect(replay.reason).toBe('retention_expired');
        expect(replay.minRetainedTxid).toBe(postPrune.minRetainedTxid);
      }
    } finally {
      try {
        await stallClient.query('ROLLBACK');
      } catch {
        // already committed
      }
      stallClient.release();
      await relayClient.end();
      await maintainerClient.end();
    }
  });

  it('Invariant I-3 (DB layer): enforces FORCE ROW LEVEL SECURITY with zero cross-tenant pool leaks under concurrent load', async () => {
    const schema = await db.createIsolatedSchema();
    const roleName = `sinval_rls_${schema.slice(-6)}`;

    // Superuser must fail assertNonBypassRlsRole
    await expect(assertNonBypassRlsRole(db.pool)).rejects.toThrow(/bypasses PostgreSQL RLS/);

    await db.pool.query(`
      CREATE ROLE "${roleName}" LOGIN PASSWORD 'rls_test_pw' NOSUPERUSER NOBYPASSRLS
    `);
    await db.pool.query(`GRANT USAGE ON SCHEMA "${schema}" TO "${roleName}"`);
    await db.pool.query(`
      CREATE TABLE "${schema}"."notes" (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        body TEXT NOT NULL
      )
    `);
    await db.pool.query(`ALTER TABLE "${schema}"."notes" ENABLE ROW LEVEL SECURITY`);
    await db.pool.query(`ALTER TABLE "${schema}"."notes" FORCE ROW LEVEL SECURITY`);
    await db.pool.query(`
      CREATE POLICY tenant_isolation ON "${schema}"."notes"
      AS RESTRICTIVE
      USING (tenant_id = nullif(current_setting('app.tenant_id', true), ''))
      WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), ''))
    `);
    await db.pool.query(`
      CREATE POLICY tenant_allow ON "${schema}"."notes"
      AS PERMISSIVE
      FOR ALL
      TO "${roleName}"
      USING (true)
      WITH CHECK (true)
    `);
    await db.pool.query(
      `GRANT SELECT, INSERT, UPDATE, DELETE ON "${schema}"."notes" TO "${roleName}"`,
    );

    await db.pool.query(
      `INSERT INTO "${schema}"."notes" (id, tenant_id, body) VALUES
        ('n-a1', 'tenant-a', 'secret-a'),
        ('n-b1', 'tenant-b', 'secret-b')`,
    );

    const parsed = new URL(db.connectionString);
    parsed.username = roleName;
    parsed.password = 'rls_test_pw';
    const appPool = new Pool({ connectionString: parsed.toString(), max: 4 });

    try {
      await expect(assertNonBypassRlsRole(appPool)).resolves.toEqual({ roleName });

      // Hammer 4 pooled connections with 40 alternating Tenant A / Tenant B transactions
      const checks = Array.from({ length: 40 }, async (_, idx) => {
        const tenant = idx % 2 === 0 ? 'tenant-a' : 'tenant-b';
        const expectedId = tenant === 'tenant-a' ? 'n-a1' : 'n-b1';
        const forbiddenId = tenant === 'tenant-a' ? 'n-b1' : 'n-a1';

        const rows = await withTenantTransaction(appPool, tenant, async (tx) => {
          const all = await tx.query<{ id: string; tenant_id: string }>(
            `SELECT id, tenant_id FROM "${schema}"."notes"`,
          );
          const directProbe = await tx.query<{ id: string }>(
            `SELECT id FROM "${schema}"."notes" WHERE id = $1`,
            [forbiddenId],
          );
          expect(directProbe.rows).toHaveLength(0);
          return all.rows;
        });

        expect(rows).toHaveLength(1);
        expect(rows[0]!.id).toBe(expectedId);
        expect(rows[0]!.tenant_id).toBe(tenant);
      });

      await Promise.all(checks);
    } finally {
      await appPool.end();
      await db.pool.query(`DROP TABLE "${schema}"."notes"`);
      await db.pool.query(`REVOKE ALL ON SCHEMA "${schema}" FROM "${roleName}"`);
      await db.pool.query(`DROP ROLE "${roleName}"`);
    }
  });
});
