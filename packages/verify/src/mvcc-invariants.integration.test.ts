import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { z } from 'zod';
import { drizzle } from 'drizzle-orm/node-postgres';
import { sql } from 'drizzle-orm';
import {
  decodeCursor,
  defineSinvalContract,
  encodeCursor,
  isVisibleInSnapshot,
  type PgSnapshot,
  type SinvalOutboxRow,
} from '@sinvaljs/core';
import {
  SinvalPgRelay,
  assertNonBypassRlsRole,
  emitHint,
  ensurePartitionHeadroom,
  ensureSinvalSchema,
  fromDrizzle,
  getCurrentSnapshot,
  listOutboxPartitions,
  pruneExpiredPartitions,
  replayFromCursor,
  streamReplayFromCursor,
  withTenantTransaction,
  type QueryExecutor,
  type SinvalRelayEvent,
  type SinvalTick,
} from '@sinvaljs/pg';
import { Pool } from 'pg';
import { ReferenceSubscriber, seededRandom } from './reference-subscriber.js';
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

/** Seeds for randomized runs; override with SINVAL_TEST_SEEDS=1,2,3 to replay a failure. */
const SEEDS = (process.env.SINVAL_TEST_SEEDS ?? '1,7,42')
  .split(',')
  .map((s) => Number.parseInt(s.trim(), 10));

function emitItem(
  executor: QueryExecutor,
  schema: string,
  entityId: string,
  wakeup: 'poll' | 'notify' = 'poll',
) {
  return emitHint(
    executor,
    contract,
    'item.changed',
    { tenantId: 't-a', scope: { workspaceId: 'ws-1' }, entityId },
    { schema, wakeup },
  );
}

/** The same hint as `emitItem`, through `sinval_emit_hint` (ADR-009). */
async function emitItemSql(
  executor: QueryExecutor,
  schema: string,
  entityId: string,
  wakeup: 'poll' | 'notify' = 'poll',
): Promise<{ txid: bigint }> {
  const res = await executor.query<{ txid: string }>(
    `SELECT pg_current_xact_id()::text AS txid
     FROM "${schema}".sinval_emit_hint('t-a', 'workspace', '{"workspaceId": "ws-1"}',
                                       'item.changed', $1, $2)`,
    [entityId, wakeup === 'notify' ? 'sinval_wake' : null],
  );
  return { txid: BigInt(res.rows[0]!.txid) };
}

function tickRows(ticks: readonly SinvalTick[]): SinvalOutboxRow[] {
  return ticks.flatMap((t) => (t.kind === 'page' ? [...t.rows] : []));
}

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

  it('Counterexample 1: a naive BIGSERIAL poller silently drops out-of-order MVCC commits', async () => {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan: 1000n });

    const t1Client = await db.pool.connect();
    const t2Client = await db.pool.connect();
    const naiveSeen = new Set<bigint>();
    let naiveCursor = 0n;
    const naivePoll = async () => {
      const res = await db.pool.query<{ seq: string }>(
        `SELECT seq::text AS seq FROM "${schema}"."sinval_outbox" WHERE seq > $1 ORDER BY seq ASC`,
        [naiveCursor.toString()],
      );
      for (const row of res.rows) {
        naiveSeen.add(BigInt(row.seq));
        naiveCursor = BigInt(row.seq);
      }
    };

    try {
      // T1 takes the lower seq but commits last; T2 takes the higher seq and commits first.
      await t1Client.query('BEGIN');
      const r1 = await emitItem(t1Client, schema, 'e-1');
      await t2Client.query('BEGIN');
      const r2 = await emitItem(t2Client, schema, 'e-2');
      await t2Client.query('COMMIT');

      await naivePoll(); // Sees T2, advances past T1's seq.
      await t1Client.query('COMMIT');
      await naivePoll(); // T1's seq is now below the cursor: lost forever.

      expect(r1.seq).toBeLessThan(r2.seq);
      expect(naiveSeen.has(r2.seq)).toBe(true);
      expect(naiveSeen.has(r1.seq)).toBe(false);
    } finally {
      t1Client.release();
      t2Client.release();
    }
  });

  it('Counterexample 2: a naive Last-Event-ID=lastSeq resume loses a lower-xid8 commit; the snapshot cursor does not', async () => {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan: 1000n });

    const t1Client = await db.pool.connect();
    const t2Client = await db.pool.connect();
    const relayClient = await db.createSessionClient();
    const ticks: SinvalTick[] = [];

    try {
      const relay = new SinvalPgRelay({
        sessionClient: relayClient,
        schema,
        useAdvisoryLock: false,
        maintenanceIntervalMs: null,
        onTick: (tick) => {
          ticks.push(tick);
        },
      });
      await relay.initializeCursor();

      await t1Client.query('BEGIN');
      const r1 = await emitItem(t1Client, schema, 'slow-tx');
      await t2Client.query('BEGIN');
      const r2 = await emitItem(t2Client, schema, 'fast-tx');
      await t2Client.query('COMMIT');

      await relay.tickOnce();
      expect(tickRows(ticks).map((r) => r.entityId)).toEqual(['fast-tx']);
      const finalTick = ticks.at(-1)!;
      const cursorAfterT2 = encodeCursor(finalTick.curSnapshot);
      expect(isVisibleInSnapshot(r1.txid, finalTick.curSnapshot)).toBe(false);

      // Client disconnects; T1 commits while it is offline.
      await t1Client.query('COMMIT');

      const naiveReplay = await db.pool.query<{ entity_id: string }>(
        `SELECT entity_id FROM "${schema}"."sinval_outbox" WHERE seq > $1 ORDER BY seq ASC`,
        [r2.seq.toString()],
      );
      expect(naiveReplay.rows.map((r) => r.entity_id)).not.toContain('slow-tx');

      const replay = await replayFromCursor(db.pool, decodeCursor(cursorAfterT2), {
        schema,
        tenantId: 't-a',
      });
      expect(replay.kind).toBe('events');
      if (replay.kind === 'events') {
        expect(replay.rows.map((r) => r.entityId)).toEqual(['slow-tx']);
        expect(replay.rows[0]!.txid).toBe(r1.txid);
      }

      // The compact v1x fallback is at-least-once: it must still include T1.
      const v1x = encodeCursor(finalTick.curSnapshot, 1);
      expect(v1x.startsWith('v1x:')).toBe(true);
      const v1xReplay = await replayFromCursor(db.pool, decodeCursor(v1x), {
        schema,
        tenantId: 't-a',
      });
      expect(v1xReplay.kind === 'events' && v1xReplay.rows.map((r) => r.entityId)).toContain(
        'slow-tx',
      );
    } finally {
      t1Client.release();
      t2Client.release();
      await relayClient.end();
    }
  });

  it('Demonstration: global outbox seq order is not commit order (why fencing uses per-entity versions, ADR-002)', async () => {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan: 1000n });
    await db.pool.query(
      `CREATE TABLE "${schema}"."items" (id TEXT PRIMARY KEY, label TEXT NOT NULL, version INT NOT NULL DEFAULT 0)`,
    );
    await db.pool.query(`INSERT INTO "${schema}"."items" (id, label) VALUES ('item-1', 'init')`);

    const t1 = await db.pool.connect();
    const t2 = await db.pool.connect();
    try {
      await t1.query('BEGIN');
      const emit1 = await emitItem(t1, schema, 'item-1');
      await t2.query('BEGIN');
      const emit2 = await emitItem(t2, schema, 'item-1');
      const res2 = await t2.query<{ version: number }>(
        `UPDATE "${schema}"."items" SET label = 'from-t2', version = version + 1 WHERE id = 'item-1' RETURNING version`,
      );
      await t2.query('COMMIT');
      const res1 = await t1.query<{ version: number }>(
        `UPDATE "${schema}"."items" SET label = 'from-t1', version = version + 1 WHERE id = 'item-1' RETURNING version`,
      );
      await t1.query('COMMIT');

      // T1 holds the lower seq yet produced the newer state: a seq-based fence would discard it.
      expect(emit1.seq).toBeLessThan(emit2.seq);
      expect(res1.rows[0]!.version).toBeGreaterThan(res2.rows[0]!.version);
    } finally {
      t1.release();
      t2.release();
    }
  });

  const I1_CASES = SEEDS.flatMap((seed) =>
    (['poll', 'notify'] as const).flatMap((wakeup) =>
      (['ts', 'sql'] as const).map((emitter) => ({ seed, wakeup, emitter })),
    ),
  );
  for (const { seed, wakeup, emitter } of I1_CASES) {
    it(`Invariant I-1 [seed ${seed}, ${wakeup}, ${emitter} emit]: zero lost events under inverted commit order and mid-stream reconnects`, async () => {
      const emit = emitter === 'ts' ? emitItem : emitItemSql;
      const rand = seededRandom(seed * 7919 + (wakeup === 'poll' ? 1 : 2));
      const schema = await db.createIsolatedSchema();
      await ensureSinvalSchema(db.pool, { schema, txidSpan: 50n, aheadPartitions: 6 });

      const relayClient = await db.createSessionClient();
      const steady = new ReferenceSubscriber(await getCurrentSnapshot(db.pool));
      // Chaos has its own PRNG so its sequence does not depend on writer timing, and always drops
      // on the third live frame so every run exercises at least one mid-stream reconnect.
      const chaosRand = seededRandom(seed * 104729 + (wakeup === 'poll' ? 3 : 4));
      let liveFrames = 0;
      const flaky = new ReferenceSubscriber(
        await getCurrentSnapshot(db.pool),
        () => ++liveFrames === 3 || chaosRand() < 0.15,
      );
      const relay = new SinvalPgRelay({
        sessionClient: relayClient,
        schema,
        wakeup,
        minPollMs: 5,
        maxPollMs: 20,
        pageSize: 4,
        txidSpan: 50n,
        aheadPartitions: 6,
        useAdvisoryLock: true,
        onTick: (tick) => {
          steady.onTick(tick);
          flaky.onTick(tick);
        },
        onError: (err) => {
          throw err;
        },
      });
      await relay.initializeCursor();
      await relay.start();

      const committed = new Set<string>();
      const aborted = new Set<string>();
      const commitOrder: bigint[] = [];
      let reconnecting = true;
      const reconnector = (async () => {
        while (reconnecting) {
          await sleep(5 + Math.floor(rand() * 30));
          await flaky.reconnect(db.pool, schema);
        }
      })();

      try {
        const writers = Array.from({ length: 40 }, async (_, idx) => {
          const client = await db.pool.connect();
          const entityId = `w-${idx}`;
          try {
            await sleep(Math.floor(rand() * 40));
            await client.query('BEGIN');
            const { txid } = await emit(client, schema, entityId, wakeup);
            await sleep(Math.floor(rand() * 120));
            if (rand() < 0.15) {
              await client.query('ROLLBACK');
              aborted.add(entityId);
            } else {
              await client.query('COMMIT');
              committed.add(entityId);
              commitOrder.push(txid);
            }
          } finally {
            client.release();
          }
        });
        await Promise.all(writers);
        await sleep(60);
        await relay.stop();
        await relay.tickOnce();
        reconnecting = false;
        await reconnector;
        await flaky.reconnect(db.pool, schema);

        // The adversarial condition actually happened: some later-committed tx had a lower txid.
        const inversions = commitOrder.filter((txid, i) =>
          commitOrder.slice(i + 1).some((t) => t < txid),
        );
        expect(inversions.length).toBeGreaterThan(0);

        for (const sub of [steady, flaky]) {
          for (const id of committed) {
            expect(sub.deliveredCounts.has(id), `${id} missing`).toBe(true);
          }
          for (const id of aborted) {
            expect(sub.deliveredCounts.has(id)).toBe(false);
          }
          expect(sub.resyncCount).toBe(0);
        }
        // Exactly once without disconnects; at-least-once (no loss) with them.
        expect(steady.duplicateCount).toBe(0);
        expect(steady.deliveredCounts.size).toBe(committed.size);
        expect(flaky.disconnects).toBeGreaterThan(0);
      } finally {
        reconnecting = false;
        await relay.stop();
        await relayClient.end();
      }
    });
  }

  it('Invariant I-2: an open emitting transaction blocks neither partition creation nor other writers; interrupted detaches are finalized', async () => {
    const schema = await db.createIsolatedSchema();
    const span = 20n;
    await ensureSinvalSchema(db.pool, { schema, txidSpan: span, aheadPartitions: 4 });

    const stallClient = await db.pool.connect();
    const relayClient = await db.createSessionClient();
    const maintainerClient = await db.createSessionClient();
    const delivered: string[] = [];
    const relay = new SinvalPgRelay({
      sessionClient: relayClient,
      schema,
      useAdvisoryLock: false,
      maintenanceIntervalMs: null,
      onTick: (tick) => {
        for (const row of tickRows([tick])) {
          delivered.push(row.entityId!);
        }
      },
    });
    const oldSnap: PgSnapshot = await relay.initializeCursor();

    try {
      // Fill a few partitions so there is something old to clean up later.
      for (let i = 0; i < 45; i++) {
        await ensurePartitionHeadroom(db.pool, { schema, txidSpan: span, aheadPartitions: 4 });
        await emitItem(db.pool, schema, `before-${i}`);
      }
      await relay.tickOnce();

      // 1. A long-running transaction that has EMITTED: it holds RowExclusiveLock on the parent.
      await stallClient.query('BEGIN');
      const stalled = await emitItem(stallClient, schema, 'stalled');

      // 2. Partition creation must not queue behind it (CREATE TABLE ... PARTITION OF would).
      for (let i = 0; i < 50; i++) {
        const started = Date.now();
        const headroom = await ensurePartitionHeadroom(db.pool, {
          schema,
          txidSpan: span,
          aheadPartitions: 4,
          lockTimeoutMs: 500,
        });
        expect(Date.now() - started).toBeLessThan(500);
        expect(headroom.skippedDueToLockTimeout).toEqual([]);
        expect(headroom.runwayTxids).toBeGreaterThan(span * 3n);
        await emitItem(db.pool, schema, `during-${i}`);
        await relay.tickOnce();
      }
      // Committed rows above the stalled xmin are delivered without waiting for it.
      expect(delivered.filter((d) => d.startsWith('during-'))).toHaveLength(50);
      expect(delivered).not.toContain('stalled');

      // 3. Cleanup while stalled: partitions wholly below the stalled txid are eligible, but
      //    DETACH CONCURRENTLY must wait for the open transaction, times out, and is left pending.
      const stallPrune = await pruneExpiredPartitions(maintainerClient, {
        schema,
        lockTimeoutMs: 200,
        statementTimeoutMs: 1000,
      });
      expect(stallPrune.skippedDueToLockTimeout.length).toBeGreaterThan(0);
      let parts = await listOutboxPartitions(db.pool, schema);
      expect(parts.some((p) => p.detachPending)).toBe(true);
      expect(parts.some((p) => p.loTxid <= stalled.txid && stalled.txid < p.hiTxid)).toBe(true);

      // 4. Running cleanup again while still stalled must not throw (old code: 55000 forever).
      await expect(
        pruneExpiredPartitions(maintainerClient, {
          schema,
          lockTimeoutMs: 200,
          statementTimeoutMs: 1000,
        }),
      ).resolves.toBeDefined();

      // 5. Once the stall commits, it is delivered and the pending detaches are FINALIZEd.
      await stallClient.query('COMMIT');
      await relay.tickOnce();
      expect(delivered).toContain('stalled');
      const postPrune = await pruneExpiredPartitions(maintainerClient, { schema });
      expect(postPrune.skippedDueToLockTimeout).toEqual([]);
      expect(postPrune.detached).toEqual(
        expect.arrayContaining([...stallPrune.skippedDueToLockTimeout]),
      );
      parts = await listOutboxPartitions(db.pool, schema);
      expect(parts.some((p) => p.detachPending)).toBe(false);

      // 6. A client whose cursor predates the dropped partitions gets resync_required.
      const replay = await replayFromCursor(db.pool, { kind: 'v1', snapshot: oldSnap }, { schema });
      expect(replay.kind).toBe('resync_required');
    } finally {
      await stallClient.query('ROLLBACK').catch(() => undefined);
      stallClient.release();
      await relayClient.end();
      await maintainerClient.end();
    }
  });

  it('replay re-checks the retention horizon: cleanup during a replay yields resync_required, not a silent gap', async () => {
    const schema = await db.createIsolatedSchema();
    const span = 10n;
    await ensureSinvalSchema(db.pool, { schema, txidSpan: span, aheadPartitions: 4 });
    const maintainerClient = await db.createSessionClient();
    const oldCursor = decodeCursor(encodeCursor(await getCurrentSnapshot(db.pool)));

    try {
      for (let i = 0; i < 40; i++) {
        await ensurePartitionHeadroom(db.pool, { schema, txidSpan: span, aheadPartitions: 4 });
        await emitItem(db.pool, schema, `r-${i}`);
      }
      // A relay has delivered all of it (cleanup never drops rows a relay has not moved past).
      await db.pool.query(
        `UPDATE "${schema}"."sinval_meta" SET leader_snapshot = pg_current_snapshot() WHERE id = 1`,
      );

      // Run partition cleanup right after the replay reads its first page.
      let diffQueries = 0;
      const racingExecutor: QueryExecutor = {
        async query(text, values) {
          const res = await db.pool.query(text, values as unknown[] | undefined);
          if (text.includes('pg_visible_in_snapshot') && ++diffQueries === 1) {
            await pruneExpiredPartitions(maintainerClient, { schema });
          }
          return res as never;
        },
      };

      const steps = [];
      for await (const step of streamReplayFromCursor(racingExecutor, oldCursor, {
        schema,
        pageSize: 5,
      })) {
        steps.push(step);
      }
      const pagedRows = steps.flatMap((s) => (s.kind === 'page' ? s.rows : []));
      // Rows really vanished mid-read...
      expect(pagedRows.length).toBeLessThan(40);
      // ...and the replay says so instead of claiming completion.
      expect(steps.at(-1)!.kind).toBe('resync_required');
      expect(steps.some((s) => s.kind === 'complete')).toBe(false);
    } finally {
      await maintainerClient.end();
    }
  });

  it('the first relay delivers hints committed before any relay ran', async () => {
    // A service whose hub accepts clients before its relay becomes leader, or an app that emits
    // before the relay is first deployed, must not lose those hints: the outbox's history starts
    // when the schema is created, not when a relay first takes the lock.
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan: 1000n });
    await emitItem(db.pool, schema, 'before-any-relay');
    const relayClient = await db.createSessionClient();
    const ticks: SinvalTick[] = [];
    const relay = new SinvalPgRelay({
      sessionClient: relayClient,
      schema,
      maintenanceIntervalMs: null,
      onTick: (t) => {
        ticks.push(t);
      },
    });
    try {
      await relay.initializeCursor();
      await relay.tickOnce();
      expect(tickRows(ticks).map((r) => r.entityId)).toEqual(['before-any-relay']);
    } finally {
      await relay.stop();
      await relayClient.end();
    }
  });

  it('pages large ticks and replays: only the final page completes a tick', async () => {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan: 1000n });
    const relayClient = await db.createSessionClient();
    const ticks: SinvalTick[] = [];
    const relay = new SinvalPgRelay({
      sessionClient: relayClient,
      schema,
      useAdvisoryLock: false,
      maintenanceIntervalMs: null,
      pageSize: 1000,
      onTick: (tick) => {
        ticks.push(tick);
      },
    });
    const start = await relay.initializeCursor();

    try {
      // 2,345 hints from a single transaction (one txid, many seqs) plus 5 more transactions.
      await withTenantTransaction(db.pool, 't-a', async (tx) => {
        for (let i = 0; i < 2345; i++) {
          await emitItem(tx, schema, `bulk-${i}`);
        }
      });
      for (let i = 0; i < 5; i++) {
        await emitItem(db.pool, schema, `single-${i}`);
      }

      expect(await relay.tickOnce()).toBe(2350);
      const pages = ticks.filter((t) => t.kind === 'page');
      expect(pages.map((p) => p.rows.length)).toEqual([1000, 1000, 350]);
      expect(pages.map((p) => p.final)).toEqual([false, false, true]);
      expect(new Set(tickRows(ticks).map((r) => r.entityId)).size).toBe(2350);

      let replayed = 0;
      let pageCount = 0;
      for await (const step of streamReplayFromCursor(
        db.pool,
        { kind: 'v1', snapshot: start },
        { schema, pageSize: 999 },
      )) {
        if (step.kind === 'page') {
          pageCount += 1;
          expect(step.rows.length).toBeLessThanOrEqual(999);
          replayed += step.rows.length;
        }
      }
      expect(pageCount).toBe(3);
      expect(replayed).toBe(2350);
    } finally {
      await relayClient.end();
    }
  });

  it('partition runway: without maintenance emits fail once runway is used up; the relay tops it up automatically', async () => {
    const schema = await db.createIsolatedSchema();
    const span = 10n;
    await ensureSinvalSchema(db.pool, { schema, txidSpan: span, aheadPartitions: 2 });

    // Hazard: burn through the runway with nobody maintaining it.
    let failure: unknown;
    for (let i = 0; i < 60 && failure === undefined; i++) {
      try {
        await emitItem(db.pool, schema, `burn-${i}`);
      } catch (err) {
        failure = err;
      }
    }
    expect(String(failure)).toMatch(/no partition of relation/);

    // Fix: a running relay keeps the runway topped up between maintenance intervals.
    const relayClient = await db.createSessionClient();
    const events: SinvalRelayEvent[] = [];
    const relay = new SinvalPgRelay({
      sessionClient: relayClient,
      schema,
      useAdvisoryLock: false,
      minPollMs: 2,
      maxPollMs: 5,
      txidSpan: span,
      // 160 txids of runway, topped up at half: room for a few slow ticks on a busy CI runner
      // (80 was not always enough on GitHub's runners).
      aheadPartitions: 16,
      maintenanceIntervalMs: 3_600_000,
      onTick: () => undefined,
      onEvent: (e) => events.push(e),
      onError: (err) => {
        throw err;
      },
    });
    await relay.start();
    try {
      await sleep(50);
      // 480 emits use the 160-txid runway three times over, so they only succeed if the relay
      // tops it up repeatedly.
      for (let i = 0; i < 480; i++) {
        await emitItem(db.pool, schema, `kept-${i}`);
        await sleep(3);
      }
      expect(events.filter((e) => e.type === 'headroom').length).toBeGreaterThan(2);
    } finally {
      await relay.stop();
      await relayClient.end();
    }
  });

  it('relay survives a terminated session when given a connect factory, and stops loudly with a fixed client', async () => {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan: 1000n });
    const appName = `sinval_relay_${schema.slice(-8)}`;
    const connect = async () => {
      const client = await db.createSessionClient();
      await client.query(`SET application_name = '${appName}'`);
      return client;
    };
    const terminateRelay = () =>
      db.pool.query(
        `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1`,
        [appName],
      );

    const delivered = new Set<string>();
    const events: SinvalRelayEvent[] = [];
    const relay = new SinvalPgRelay({
      connect,
      schema,
      minPollMs: 5,
      maxPollMs: 20,
      maintenanceIntervalMs: null,
      onTick: (tick) => {
        for (const row of tickRows([tick])) delivered.add(row.entityId!);
      },
      onEvent: (e) => events.push(e),
    });
    // Pin the starting cursor first: a fresh relay starts from "now", so an emit racing the
    // loop's first snapshot would (correctly) not be delivered.
    await relay.initializeCursor();
    await relay.start();
    try {
      await emitItem(db.pool, schema, 'before-kill');
      await sleep(100);
      await terminateRelay();
      await emitItem(db.pool, schema, 'after-kill');
      for (let i = 0; i < 100 && !delivered.has('after-kill'); i++) await sleep(20);

      expect(delivered).toContain('before-kill');
      expect(delivered).toContain('after-kill');
      expect(events.some((e) => e.type === 'connection_lost')).toBe(true);
      expect(events.some((e) => e.type === 'reconnected')).toBe(true);
      expect(events.filter((e) => e.type === 'leader_acquired').length).toBeGreaterThanOrEqual(2);
      expect(relay.isLeader).toBe(true);
    } finally {
      await relay.stop();
    }

    // Fixed client: no way to reconnect, so the relay must stop and report, not spin forever.
    const fixed = await connect();
    const errors: unknown[] = [];
    const fixedRelay = new SinvalPgRelay({
      sessionClient: fixed,
      schema,
      minPollMs: 5,
      maxPollMs: 20,
      maintenanceIntervalMs: null,
      onTick: () => undefined,
      onError: (err) => errors.push(err),
    });
    await fixedRelay.start();
    await sleep(60);
    expect(fixedRelay.isLeader).toBe(true);
    await terminateRelay();
    for (let i = 0; i < 100 && fixedRelay.isRunning; i++) await sleep(20);
    expect(fixedRelay.isRunning).toBe(false);
    expect(fixedRelay.isLeader).toBe(false);
    expect(errors.length).toBeGreaterThan(0);
    await fixedRelay.stop();
  });

  it('fromDrizzle: emit commits and rolls back with the Drizzle transaction; the root db is rejected', async () => {
    const schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan: 1000n });
    const orm = drizzle(db.pool);
    const count = async (id: string) =>
      (
        await db.pool.query(
          `SELECT count(*)::int AS n FROM "${schema}"."sinval_outbox" WHERE entity_id = $1`,
          [id],
        )
      ).rows[0].n as number;

    const committedTxid = await orm.transaction(async (tx) => {
      const res = await tx.execute(sql`SELECT pg_current_xact_id()::text AS xid`);
      const { txid } = await emitItem(fromDrizzle(tx), schema, 'drizzle-commit');
      expect(txid.toString()).toBe((res.rows[0] as { xid: string }).xid);
      return txid;
    });
    expect(committedTxid).toBeGreaterThan(0n);
    expect(await count('drizzle-commit')).toBe(1);

    await expect(
      orm.transaction(async (tx) => {
        await emitItem(fromDrizzle(tx), schema, 'drizzle-rollback');
        throw new Error('domain failure');
      }),
    ).rejects.toThrow('domain failure');
    expect(await count('drizzle-rollback')).toBe(0);

    expect(() => fromDrizzle(orm as never)).toThrow(/root Drizzle `db`/);
  });

  it('Invariant I-3 (DB layer): FORCE ROW LEVEL SECURITY with zero cross-tenant reads or GUC leaks across pooled connections', async () => {
    const schema = await db.createIsolatedSchema();
    const roleName = `sinval_rls_${schema.slice(-6)}`;

    await expect(assertNonBypassRlsRole(db.pool)).rejects.toThrow(/bypasses PostgreSQL RLS/);

    await db.pool.query(
      `CREATE ROLE "${roleName}" LOGIN PASSWORD 'rls_test_pw' NOSUPERUSER NOBYPASSRLS`,
    );
    await db.pool.query(`GRANT USAGE ON SCHEMA "${schema}" TO "${roleName}"`);
    await db.pool.query(
      `CREATE TABLE "${schema}"."notes" (id TEXT PRIMARY KEY, tenant_id TEXT NOT NULL, body TEXT NOT NULL)`,
    );
    await db.pool.query(`ALTER TABLE "${schema}"."notes" ENABLE ROW LEVEL SECURITY`);
    await db.pool.query(`ALTER TABLE "${schema}"."notes" FORCE ROW LEVEL SECURITY`);
    await db.pool.query(`
      CREATE POLICY tenant_isolation ON "${schema}"."notes"
      USING (tenant_id = nullif(current_setting('app.tenant_id', true), ''))
      WITH CHECK (tenant_id = nullif(current_setting('app.tenant_id', true), ''))
    `);
    await db.pool.query(
      `GRANT SELECT, INSERT, UPDATE, DELETE ON "${schema}"."notes" TO "${roleName}"`,
    );
    await db.pool.query(
      `INSERT INTO "${schema}"."notes" (id, tenant_id, body) VALUES ('n-a1', 'tenant-a', 'secret-a'), ('n-b1', 'tenant-b', 'secret-b')`,
    );

    const parsed = new URL(db.connectionString);
    parsed.username = roleName;
    parsed.password = 'rls_test_pw';
    const appPool = new Pool({ connectionString: parsed.toString(), max: 4 });

    try {
      await expect(assertNonBypassRlsRole(appPool)).resolves.toEqual({ roleName });

      const checks = Array.from({ length: 40 }, async (_, idx) => {
        const tenant = idx % 2 === 0 ? 'tenant-a' : 'tenant-b';
        const expectedId = tenant === 'tenant-a' ? 'n-a1' : 'n-b1';
        const forbiddenId = tenant === 'tenant-a' ? 'n-b1' : 'n-a1';
        const rows = await withTenantTransaction(appPool, tenant, async (tx) => {
          const probe = await tx.query(`SELECT id FROM "${schema}"."notes" WHERE id = $1`, [
            forbiddenId,
          ]);
          expect(probe.rows).toHaveLength(0);
          return (await tx.query<{ id: string }>(`SELECT id FROM "${schema}"."notes"`)).rows;
        });
        expect(rows.map((r) => r.id)).toEqual([expectedId]);
      });
      await Promise.all(checks);

      // After the transactions, no pooled connection still carries a tenant: reads see nothing.
      const leaks = await Promise.all(
        Array.from({ length: 8 }, () =>
          appPool.query<{ tenant: string | null; n: number }>(
            `SELECT nullif(current_setting('app.tenant_id', true), '') AS tenant,
                    (SELECT count(*)::int FROM "${schema}"."notes") AS n`,
          ),
        ),
      );
      for (const res of leaks) {
        expect(res.rows[0]!.tenant).toBeNull();
        expect(res.rows[0]!.n).toBe(0);
      }
    } finally {
      await appPool.end();
      await db.pool.query(`DROP TABLE "${schema}"."notes"`);
      await db.pool.query(`REVOKE ALL ON SCHEMA "${schema}" FROM "${roleName}"`);
      await db.pool.query(`DROP ROLE "${roleName}"`);
    }
  });
});
