import { type PgSnapshot, parsePgSnapshot } from '@sinval/core';
import { type Client } from 'pg';
import { type QueryExecutor } from './executor.js';

export interface SinvalSchemaOptions {
  /** PostgreSQL schema containing sinval tables. Defaults to `public`. */
  readonly schema?: string;
  /** Number of 64-bit transaction IDs covered by each `xid8` range partition. Defaults to 1,000,000. */
  readonly txidSpan?: bigint;
  /** Number of ahead-of-time partitions to maintain past the active txid. Defaults to 4. */
  readonly aheadPartitions?: number;
}

export interface OutboxPartitionInfo {
  readonly tableName: string;
  readonly loTxid: bigint;
  readonly hiTxid: bigint;
}

export interface PartitionHeadroomResult {
  readonly currentTxid: bigint;
  readonly created: readonly string[];
  readonly partitions: readonly OutboxPartitionInfo[];
  readonly aheadCount: number;
}

export interface PrunePartitionsOptions {
  readonly schema?: string;
  /**
   * Minimum XID distance kept behind `curSnap.xmin` so recently disconnected
   * clients can replay without hitting `resync_required`. Defaults to 0 (test-friendly;
   * production deployments typically keep e.g. 500_000+ XIDs).
   */
  readonly retainMinTxids?: bigint;
  /** Safe leader xmin; partitions with `hiTxid >= safeLeaderXmin` are never detached. */
  readonly safeLeaderXmin?: bigint;
  /** `SET lock_timeout` applied around `DETACH PARTITION CONCURRENTLY`. Defaults to 2000ms. */
  readonly lockTimeoutMs?: number;
}

export interface PrunePartitionsResult {
  readonly detached: readonly string[];
  readonly skippedDueToLockTimeout: readonly string[];
  readonly minRetainedTxid: bigint;
}

const PG_IDENT_RE = /^[a-z_][a-z0-9_]{0,62}$/;
const PART_BOUND_RE = /^FOR VALUES FROM \('([0-9]+)'\) TO \('([0-9]+)'\)$/;

export const DEFAULT_TXID_SPAN = 1_000_000n;
export const DEFAULT_AHEAD_PARTITIONS = 4;

export function assertValidIdent(name: string, label: string): string {
  if (!PG_IDENT_RE.test(name)) {
    throw new Error(`Invalid PostgreSQL ${label}: "${name}"`);
  }
  return name;
}

function alignDown(value: bigint, span: bigint): bigint {
  return (value / span) * span;
}

function partitionTableName(loTxid: bigint, hiTxid: bigint): string {
  return `sinval_outbox_p_${loTxid}_${hiTxid}`;
}

/**
 * Create the `sinval_outbox` (`PARTITION BY RANGE (txid)`, NO default partition)
 * and `sinval_meta` singleton table, and pre-create ahead-of-time `xid8` partitions.
 */
export async function ensureSinvalSchema(
  executor: QueryExecutor,
  options: SinvalSchemaOptions = {},
): Promise<PartitionHeadroomResult> {
  const schema = assertValidIdent(options.schema ?? 'public', 'schema name');
  const txidSpan = options.txidSpan ?? DEFAULT_TXID_SPAN;
  const aheadPartitions = options.aheadPartitions ?? DEFAULT_AHEAD_PARTITIONS;
  if (txidSpan <= 0n) {
    throw new Error('txidSpan must be positive.');
  }
  if (aheadPartitions < 1) {
    throw new Error('aheadPartitions must be at least 1.');
  }

  await executor.query(`
    CREATE TABLE IF NOT EXISTS "${schema}"."sinval_outbox" (
      txid       XID8 NOT NULL DEFAULT pg_current_xact_id(),
      seq        BIGINT GENERATED ALWAYS AS IDENTITY,
      tenant_id  TEXT NOT NULL,
      scope_key  TEXT NOT NULL,
      event_type TEXT NOT NULL,
      entity_id  TEXT,
      PRIMARY KEY (txid, seq)
    ) PARTITION BY RANGE (txid)
  `);

  await executor.query(`
    CREATE INDEX IF NOT EXISTS "sinval_outbox_scope_txid_idx"
    ON "${schema}"."sinval_outbox" (tenant_id, scope_key, txid, seq)
  `);

  await executor.query(`
    CREATE TABLE IF NOT EXISTS "${schema}"."sinval_meta" (
      id                INT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
      min_retained_txid XID8 NOT NULL DEFAULT '0'::xid8,
      leader_snapshot   PG_SNAPSHOT,
      updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
    )
  `);

  await executor.query(`
    INSERT INTO "${schema}"."sinval_meta" (id, min_retained_txid)
    VALUES (1, '0'::xid8)
    ON CONFLICT (id) DO NOTHING
  `);

  return ensurePartitionHeadroom(executor, { schema, txidSpan, aheadPartitions });
}

/**
 * List existing `xid8` range partitions attached to `sinval_outbox`, sorted by `loTxid`.
 */
export async function listOutboxPartitions(
  executor: QueryExecutor,
  schemaName = 'public',
): Promise<OutboxPartitionInfo[]> {
  const schema = assertValidIdent(schemaName, 'schema name');
  const res = await executor.query<{
    relname: string;
    bound_expr: string;
  }>(
    `SELECT c.relname, pg_get_expr(c.relpartbound, c.oid) AS bound_expr
     FROM pg_inherits i
     JOIN pg_class p ON p.oid = i.inhparent
     JOIN pg_namespace pn ON pn.oid = p.relnamespace
     JOIN pg_class c ON c.oid = i.inhrelid
     WHERE pn.nspname = $1
       AND p.relname = 'sinval_outbox'
       AND c.relispartition = true`,
    [schema],
  );

  const partitions: OutboxPartitionInfo[] = [];
  for (const row of res.rows) {
    const match = PART_BOUND_RE.exec(row.bound_expr);
    if (!match) {
      continue;
    }
    partitions.push({
      tableName: row.relname,
      loTxid: BigInt(match[1]!),
      hiTxid: BigInt(match[2]!),
    });
  }
  partitions.sort((a, b) => (a.loTxid < b.loTxid ? -1 : a.loTxid > b.loTxid ? 1 : 0));
  return partitions;
}

/**
 * Ensure `sinval_outbox` has contiguous `xid8` partitions covering the current
 * transaction ID and `aheadPartitions` spans beyond it. Never creates a `DEFAULT`
 * partition (ADR-003), so `DETACH PARTITION CONCURRENTLY` always remains available.
 */
export async function ensurePartitionHeadroom(
  executor: QueryExecutor,
  options: SinvalSchemaOptions = {},
): Promise<PartitionHeadroomResult> {
  const schema = assertValidIdent(options.schema ?? 'public', 'schema name');
  const txidSpan = options.txidSpan ?? DEFAULT_TXID_SPAN;
  const aheadPartitions = options.aheadPartitions ?? DEFAULT_AHEAD_PARTITIONS;

  const snapRes = await executor.query<{ xmax: string }>(
    `SELECT pg_snapshot_xmax(pg_current_snapshot())::text AS xmax`,
  );
  const currentTxid = BigInt(snapRes.rows[0]!.xmax);
  const existing = await listOutboxPartitions(executor, schema);

  const existingByLo = new Map<bigint, OutboxPartitionInfo>();
  let highestHi: bigint | undefined;
  for (const p of existing) {
    existingByLo.set(p.loTxid, p);
    if (highestHi === undefined || p.hiTxid > highestHi) {
      highestHi = p.hiTxid;
    }
  }

  const startLo =
    highestHi !== undefined && highestHi > currentTxid
      ? highestHi
      : alignDown(currentTxid, txidSpan);
  const targetHi = alignDown(currentTxid, txidSpan) + BigInt(aheadPartitions + 1) * txidSpan;

  const created: string[] = [];
  // Ensure the active partition covering currentTxid exists first if no partition covers it.
  const activeLo = alignDown(currentTxid, txidSpan);
  const coversCurrent = existing.some((p) => p.loTxid <= currentTxid && currentTxid < p.hiTxid);
  let cursorLo = coversCurrent ? startLo : activeLo;

  while (cursorLo < targetHi) {
    const cursorHi = cursorLo + txidSpan;
    if (!existingByLo.has(cursorLo)) {
      const child = partitionTableName(cursorLo, cursorHi);
      // Guard against overlap with any pre-existing custom-sized partition.
      const overlaps = existing.some((p) => p.loTxid < cursorHi && cursorLo < p.hiTxid);
      if (!overlaps) {
        await executor.query(
          `CREATE TABLE IF NOT EXISTS "${schema}"."${child}"
           PARTITION OF "${schema}"."sinval_outbox"
           FOR VALUES FROM ('${cursorLo}'::xid8) TO ('${cursorHi}'::xid8)`,
        );
        created.push(child);
      }
    }
    cursorLo = cursorHi;
  }

  const partitions = await listOutboxPartitions(executor, schema);
  const aheadCount = partitions.filter((p) => p.loTxid > currentTxid).length;
  return { currentTxid, created, partitions, aheadCount };
}

/**
 * Safely detach and drop expired `xid8` partitions without acquiring an
 * `ACCESS EXCLUSIVE` lock on `sinval_outbox` (ADR-003).
 *
 * Must be called on a dedicated autocommit session `pg.Client` (PostgreSQL
 * forbids `DETACH PARTITION CONCURRENTLY` inside an explicit transaction block).
 */
export async function pruneExpiredPartitions(
  sessionClient: Client,
  options: PrunePartitionsOptions = {},
): Promise<PrunePartitionsResult> {
  const schema = assertValidIdent(options.schema ?? 'public', 'schema name');
  const retainMinTxids = options.retainMinTxids ?? 0n;
  const lockTimeoutMs = options.lockTimeoutMs ?? 2000;
  if (!Number.isInteger(lockTimeoutMs) || lockTimeoutMs < 1) {
    throw new Error('lockTimeoutMs must be a positive integer.');
  }

  const stateRes = await sessionClient.query<{
    snap: string;
    min_retained_txid: string;
    leader_snapshot: string | null;
  }>(
    `SELECT pg_current_snapshot()::text AS snap,
            m.min_retained_txid::text AS min_retained_txid,
            m.leader_snapshot::text AS leader_snapshot
     FROM "${schema}"."sinval_meta" m
     WHERE m.id = 1`,
  );
  const stateRow = stateRes.rows[0];
  if (!stateRow) {
    throw new Error(`sinval_meta singleton row missing in schema "${schema}".`);
  }

  const curSnap: PgSnapshot = parsePgSnapshot(stateRow.snap);
  let minRetainedTxid = BigInt(stateRow.min_retained_txid);

  // Conservative safe ceiling: never drop any partition whose hiTxid >= current xmin
  // OR >= persisted/supplied leader xmin (Invariant: NoUnsafePartitionDrop).
  let safeCeiling = curSnap.xmin;
  if (stateRow.leader_snapshot !== null) {
    const leaderXmin = parsePgSnapshot(stateRow.leader_snapshot).xmin;
    if (leaderXmin < safeCeiling) {
      safeCeiling = leaderXmin;
    }
  }
  if (options.safeLeaderXmin !== undefined && options.safeLeaderXmin < safeCeiling) {
    safeCeiling = options.safeLeaderXmin;
  }

  const retentionCutoff = safeCeiling > retainMinTxids ? safeCeiling - retainMinTxids : 0n;
  const partitions = await listOutboxPartitions(sessionClient, schema);

  const detached: string[] = [];
  const skippedDueToLockTimeout: string[] = [];

  for (const part of partitions) {
    // Strictly less than retentionCutoff AND strictly less than safeCeiling
    if (part.hiTxid >= retentionCutoff || part.hiTxid >= safeCeiling) {
      continue;
    }

    // 1. Advance min_retained_txid BEFORE detaching so concurrent reconnects
    //    know deterministically that cursors below part.hiTxid require resync.
    const metaRes = await sessionClient.query<{ min_retained_txid: string }>(
      `UPDATE "${schema}"."sinval_meta"
       SET min_retained_txid = GREATEST(min_retained_txid, $1::xid8),
           updated_at = now()
       WHERE id = 1
       RETURNING min_retained_txid::text AS min_retained_txid`,
      [part.hiTxid.toString()],
    );
    minRetainedTxid = BigInt(metaRes.rows[0]!.min_retained_txid);

    // 2. Non-blocking DETACH CONCURRENTLY bounded by lock_timeout.
    const safeChild = assertValidIdent(part.tableName, 'partition table name');
    await sessionClient.query(`SET lock_timeout = '${lockTimeoutMs}ms'`);
    try {
      await sessionClient.query(
        `ALTER TABLE "${schema}"."sinval_outbox" DETACH PARTITION "${schema}"."${safeChild}" CONCURRENTLY`,
      );
      await sessionClient.query(`DROP TABLE IF EXISTS "${schema}"."${safeChild}"`);
      detached.push(safeChild);
    } catch (err) {
      const pgErr = err as { code?: string };
      // 55P03 = lock_not_available (lock_timeout exceeded)
      if (pgErr.code === '55P03') {
        skippedDueToLockTimeout.push(safeChild);
        continue;
      }
      throw err;
    } finally {
      await sessionClient.query('RESET lock_timeout');
    }
  }

  return { detached, skippedDueToLockTimeout, minRetainedTxid };
}
