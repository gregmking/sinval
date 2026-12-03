import { type PgSnapshot, parsePgSnapshot } from '@sinvaljs/core';
import type { Client } from 'pg';
import type { QueryExecutor } from './executor.js';
import { ensureSinvalFunctions } from './sql-functions.js';

export interface SinvalSchemaOptions {
  /** PostgreSQL schema containing sinval tables. Defaults to `public`. */
  readonly schema?: string;
  /** Number of 64-bit transaction IDs covered by each `xid8` range partition. Defaults to 1,000,000. */
  readonly txidSpan?: bigint;
  /** Number of ahead-of-time partitions to maintain past the active txid. Defaults to 4. */
  readonly aheadPartitions?: number;
  /**
   * `lock_timeout` for attaching a new partition. `ATTACH PARTITION` only needs
   * `SHARE UPDATE EXCLUSIVE` on the parent, but it still must not queue indefinitely behind a
   * conflicting lock. Defaults to 1000ms.
   */
  readonly lockTimeoutMs?: number;
}

export interface OutboxPartitionInfo {
  readonly tableName: string;
  readonly loTxid: bigint;
  readonly hiTxid: bigint;
  /** True when a previous `DETACH ... CONCURRENTLY` was interrupted and needs `FINALIZE`. */
  readonly detachPending: boolean;
}

export interface PartitionHeadroomResult {
  /** `pg_snapshot_xmax(pg_current_snapshot())` when the check ran: the next txid to be assigned. */
  readonly currentTxid: bigint;
  readonly created: readonly string[];
  /** Partitions that could not be attached within `lockTimeoutMs`; retried on the next run. */
  readonly skippedDueToLockTimeout: readonly string[];
  readonly partitions: readonly OutboxPartitionInfo[];
  /** Number of attached partitions wholly above `currentTxid`. */
  readonly aheadCount: number;
  /**
   * Transaction IDs left before `emit()` would fail with "no partition of relation found".
   * `0n` means writes are failing right now.
   */
  readonly runwayTxids: bigint;
}

export interface PrunePartitionsOptions {
  readonly schema?: string;
  /**
   * Keep outbox rows for at least this long so disconnected clients can catch up without a
   * `resync_required`. Measured with the `sinval_txid_clock` table that maintenance fills in.
   * When omitted, only `retainMinTxids` applies.
   */
  readonly retainForMs?: number;
  /**
   * Minimum XID distance kept behind the safe ceiling. Defaults to 0. Prefer `retainForMs`:
   * transaction IDs are consumed by every write in the cluster, so XID distance is not a stable
   * proxy for time.
   */
  readonly retainMinTxids?: bigint;
  /** Safe leader xmin; partitions with `hiTxid > safeLeaderXmin` are never detached. */
  readonly safeLeaderXmin?: bigint;
  /** `lock_timeout` for each detach step. Defaults to 1000ms. */
  readonly lockTimeoutMs?: number;
  /**
   * `statement_timeout` for each detach step. `DETACH ... CONCURRENTLY` waits for transactions
   * that may still see the partition; this bounds that wait. Defaults to 5000ms.
   */
  readonly statementTimeoutMs?: number;
}

export interface PrunePartitionsResult {
  readonly detached: readonly string[];
  /**
   * Partitions whose detach timed out. A timeout after `DETACH ... CONCURRENTLY`'s first phase
   * leaves the partition "pending detach"; the next run completes it with `FINALIZE`.
   */
  readonly skippedDueToLockTimeout: readonly string[];
  readonly minRetainedTxid: bigint;
}

const PG_IDENT_RE = /^[a-z_][a-z0-9_]{0,62}$/;
const PART_BOUND_RE = /^FOR VALUES FROM \('([0-9]+)'\) TO \('([0-9]+)'\)$/;

/** 55P03 = lock_not_available (lock_timeout); 57014 = query_canceled (statement_timeout). */
const TIMEOUT_CODES = new Set(['55P03', '57014']);

export const DEFAULT_TXID_SPAN = 1_000_000n;
export const DEFAULT_AHEAD_PARTITIONS = 4;
export const DEFAULT_LOCK_TIMEOUT_MS = 1000;
export const DEFAULT_STATEMENT_TIMEOUT_MS = 5000;

export function assertValidIdent(name: string, label: string): string {
  if (!PG_IDENT_RE.test(name)) {
    throw new Error(`Invalid PostgreSQL ${label}: "${name}"`);
  }
  return name;
}

function assertPositiveInt(value: number, label: string): number {
  if (!Number.isInteger(value) || value < 1) {
    throw new Error(`${label} must be a positive integer.`);
  }
  return value;
}

export function isPgTimeoutError(err: unknown): boolean {
  const code = (err as { code?: unknown } | null)?.code;
  return typeof code === 'string' && TIMEOUT_CODES.has(code);
}

function alignDown(value: bigint, span: bigint): bigint {
  return (value / span) * span;
}

function partitionTableName(loTxid: bigint, hiTxid: bigint): string {
  return `sinval_outbox_p_${loTxid}_${hiTxid}`;
}

/**
 * Create the `sinval_outbox` (`PARTITION BY RANGE (txid)`, NO default partition), the
 * `sinval_meta` singleton, and the `sinval_txid_clock` table; install the SQL emit functions and
 * the (empty) contract tables; then pre-create partitions.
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
  assertPositiveInt(aheadPartitions, 'aheadPartitions');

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

  // Until a relay has run, the outbox's history starts here. Without this, the first leader
  // starts from whatever snapshot is current when it takes the lock, and skips everything
  // committed before: hints emitted before any relay ran, and hints for clients that connected
  // to a hub before its relay became leader.
  await executor.query(`
    UPDATE "${schema}"."sinval_meta"
    SET leader_snapshot = pg_current_snapshot(), updated_at = now()
    WHERE id = 1 AND leader_snapshot IS NULL
  `);

  // Maps wall-clock time to txid so retention can be configured in time units (ADR-003).
  await executor.query(`
    CREATE TABLE IF NOT EXISTS "${schema}"."sinval_txid_clock" (
      observed_at TIMESTAMPTZ PRIMARY KEY DEFAULT clock_timestamp(),
      next_txid   XID8 NOT NULL
    )
  `);

  await ensureSinvalFunctions(executor, { schema });

  return ensurePartitionHeadroom(executor, options);
}

/**
 * List `xid8` range partitions attached to `sinval_outbox` (including ones pending detach),
 * sorted by `loTxid`.
 */
export async function listOutboxPartitions(
  executor: QueryExecutor,
  schemaName = 'public',
): Promise<OutboxPartitionInfo[]> {
  const schema = assertValidIdent(schemaName, 'schema name');
  const res = await executor.query<{
    relname: string;
    bound_expr: string;
    detach_pending: boolean;
  }>(
    `SELECT c.relname,
            pg_get_expr(c.relpartbound, c.oid) AS bound_expr,
            i.inhdetachpending AS detach_pending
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
      detachPending: row.detach_pending,
    });
  }
  partitions.sort((a, b) => (a.loTxid < b.loTxid ? -1 : a.loTxid > b.loTxid ? 1 : 0));
  return partitions;
}

/**
 * Transaction IDs from `fromTxid` up to the first gap in partition coverage.
 */
export function contiguousRunway(
  partitions: readonly OutboxPartitionInfo[],
  fromTxid: bigint,
): bigint {
  let edge = fromTxid;
  for (const p of partitions) {
    if (!p.detachPending && p.loTxid <= edge && edge < p.hiTxid) {
      edge = p.hiTxid;
    }
  }
  return edge - fromTxid;
}

/**
 * Ensure `sinval_outbox` has contiguous `xid8` partitions covering the current transaction ID and
 * `aheadPartitions` spans beyond it, and record a `sinval_txid_clock` sample.
 *
 * New partitions are created as standalone tables and then attached. `CREATE TABLE ... PARTITION
 * OF` takes `ACCESS EXCLUSIVE` on the parent, so it queues behind any open transaction that has
 * emitted, and every later `emit()` then queues behind it: a write outage. `ATTACH PARTITION`
 * needs only `SHARE UPDATE EXCLUSIVE`. Each create+attach runs as one implicit transaction with
 * `SET LOCAL lock_timeout`, so a timeout rolls back cleanly and is retried on the next run.
 *
 * Never creates a `DEFAULT` partition (ADR-003), so `DETACH PARTITION CONCURRENTLY` stays available.
 */
export async function ensurePartitionHeadroom(
  executor: QueryExecutor,
  options: SinvalSchemaOptions = {},
): Promise<PartitionHeadroomResult> {
  const schema = assertValidIdent(options.schema ?? 'public', 'schema name');
  const txidSpan = options.txidSpan ?? DEFAULT_TXID_SPAN;
  const aheadPartitions = options.aheadPartitions ?? DEFAULT_AHEAD_PARTITIONS;
  const lockTimeoutMs = assertPositiveInt(
    options.lockTimeoutMs ?? DEFAULT_LOCK_TIMEOUT_MS,
    'lockTimeoutMs',
  );

  const snapRes = await executor.query<{ xmax: string }>(
    `SELECT pg_snapshot_xmax(pg_current_snapshot())::text AS xmax`,
  );
  const currentTxid = BigInt(snapRes.rows[0]!.xmax);
  const existing = await listOutboxPartitions(executor, schema);

  const activeLo = alignDown(currentTxid, txidSpan);
  const targetHi = activeLo + BigInt(aheadPartitions + 1) * txidSpan;

  const created: string[] = [];
  const skippedDueToLockTimeout: string[] = [];

  for (let lo = activeLo; lo < targetHi; lo += txidSpan) {
    const hi = lo + txidSpan;
    // Skip ranges already covered (including by custom-sized partitions).
    if (existing.some((p) => p.loTxid < hi && lo < p.hiTxid)) {
      continue;
    }
    const child = partitionTableName(lo, hi);
    try {
      // One simple-protocol query = one implicit transaction on one connection (works with pools).
      await executor.query(
        `SET LOCAL lock_timeout = '${lockTimeoutMs}ms';
         CREATE TABLE IF NOT EXISTS "${schema}"."${child}"
           (LIKE "${schema}"."sinval_outbox" INCLUDING DEFAULTS);
         ALTER TABLE "${schema}"."sinval_outbox"
           ATTACH PARTITION "${schema}"."${child}"
           FOR VALUES FROM ('${lo}') TO ('${hi}')`,
      );
      created.push(child);
    } catch (err) {
      if (isPgTimeoutError(err)) {
        skippedDueToLockTimeout.push(child);
        continue;
      }
      throw err;
    }
  }

  await executor.query(
    `INSERT INTO "${schema}"."sinval_txid_clock" (observed_at, next_txid)
     VALUES (clock_timestamp(), $1::xid8)
     ON CONFLICT (observed_at) DO NOTHING`,
    [currentTxid.toString()],
  );

  const partitions = await listOutboxPartitions(executor, schema);
  return {
    currentTxid,
    created,
    skippedDueToLockTimeout,
    partitions,
    aheadCount: partitions.filter((p) => p.loTxid > currentTxid).length,
    runwayTxids: contiguousRunway(partitions, currentTxid),
  };
}

/**
 * Safely detach and drop expired `xid8` partitions without an `ACCESS EXCLUSIVE` lock on
 * `sinval_outbox` (ADR-003).
 *
 * Must be called on a dedicated autocommit session `pg.Client`: PostgreSQL forbids
 * `DETACH PARTITION CONCURRENTLY` inside a transaction block (including an implicit
 * multi-statement one), so the timeouts are set as separate session-level statements.
 */
export async function pruneExpiredPartitions(
  sessionClient: Client,
  options: PrunePartitionsOptions = {},
): Promise<PrunePartitionsResult> {
  const schema = assertValidIdent(options.schema ?? 'public', 'schema name');
  const retainMinTxids = options.retainMinTxids ?? 0n;
  const lockTimeoutMs = assertPositiveInt(
    options.lockTimeoutMs ?? DEFAULT_LOCK_TIMEOUT_MS,
    'lockTimeoutMs',
  );
  const statementTimeoutMs = assertPositiveInt(
    options.statementTimeoutMs ?? DEFAULT_STATEMENT_TIMEOUT_MS,
    'statementTimeoutMs',
  );
  if (options.retainForMs !== undefined) {
    assertPositiveInt(options.retainForMs, 'retainForMs');
  }

  const stateRes = await sessionClient.query<{
    snap: string;
    min_retained_txid: string;
    leader_snapshot: string | null;
    clock_cutoff: string | null;
  }>(
    `SELECT pg_current_snapshot()::text AS snap,
            m.min_retained_txid::text AS min_retained_txid,
            m.leader_snapshot::text AS leader_snapshot,
            -- Newest old-enough sample. Not max(next_txid): xid8 has no max() aggregate before
            -- PostgreSQL 16. next_txid grows with observed_at, and a slightly older sample only
            -- retains more.
            (SELECT c.next_txid::text
               FROM "${schema}"."sinval_txid_clock" c
              WHERE c.observed_at <= clock_timestamp() - make_interval(secs => $1::double precision)
              ORDER BY c.observed_at DESC
              LIMIT 1
            ) AS clock_cutoff
     FROM "${schema}"."sinval_meta" m
     WHERE m.id = 1`,
    [(options.retainForMs ?? 0) / 1000],
  );
  const stateRow = stateRes.rows[0];
  if (!stateRow) {
    throw new Error(`sinval_meta singleton row missing in schema "${schema}".`);
  }

  const curSnap: PgSnapshot = parsePgSnapshot(stateRow.snap);
  let minRetainedTxid = BigInt(stateRow.min_retained_txid);

  // Never drop rows that the cluster's oldest running transaction or the relay leader has not
  // yet moved past (Invariant: NoUnsafePartitionDrop).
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

  let retentionCutoff = safeCeiling > retainMinTxids ? safeCeiling - retainMinTxids : 0n;
  if (options.retainForMs !== undefined) {
    // No clock sample old enough yet means nothing is old enough to drop.
    const timeCutoff = stateRow.clock_cutoff === null ? 0n : BigInt(stateRow.clock_cutoff);
    if (timeCutoff < retentionCutoff) {
      retentionCutoff = timeCutoff;
    }
  }

  // PostgreSQL allows only ONE pending detach per partitioned table: while one exists, any other
  // DETACH ... CONCURRENTLY fails with 55000. So a pending partition (left by an earlier timed-out
  // run) is finalized first, and the loop stops at the first timeout.
  const partitions = (await listOutboxPartitions(sessionClient, schema)).sort(
    (a, b) => Number(b.detachPending) - Number(a.detachPending),
  );
  const detached: string[] = [];
  const skippedDueToLockTimeout: string[] = [];

  await sessionClient.query(`SET lock_timeout = '${lockTimeoutMs}ms'`);
  await sessionClient.query(`SET statement_timeout = '${statementTimeoutMs}ms'`);
  try {
    for (const part of partitions) {
      // A pending partition was eligible when its detach started and min_retained_txid already
      // covers it, so it is always finished. Otherwise every row in [lo, hi) has txid < hi, so
      // hi <= both ceilings is sufficient.
      if (!part.detachPending && (part.hiTxid > retentionCutoff || part.hiTxid > safeCeiling)) {
        continue;
      }

      // 1. Advance min_retained_txid BEFORE detaching, so a concurrent replay that started from
      //    an older cursor sees the horizon move (replayFromCursor re-checks it after reading).
      const metaRes = await sessionClient.query<{ min_retained_txid: string }>(
        `UPDATE "${schema}"."sinval_meta"
         SET min_retained_txid = GREATEST(min_retained_txid, $1::xid8),
             updated_at = now()
         WHERE id = 1
         RETURNING min_retained_txid::text AS min_retained_txid`,
        [part.hiTxid.toString()],
      );
      minRetainedTxid = BigInt(metaRes.rows[0]!.min_retained_txid);

      // 2. Detach without ACCESS EXCLUSIVE on the parent. A timeout in CONCURRENTLY's second
      //    phase (waiting for older transactions) leaves the partition "pending detach"; retrying
      //    CONCURRENTLY then fails with 55000, and only FINALIZE completes it.
      const child = assertValidIdent(part.tableName, 'partition table name');
      const mode = part.detachPending ? 'FINALIZE' : 'CONCURRENTLY';
      try {
        await sessionClient.query(
          `ALTER TABLE "${schema}"."sinval_outbox" DETACH PARTITION "${schema}"."${child}" ${mode}`,
        );
      } catch (err) {
        if (isPgTimeoutError(err)) {
          // The partition is now (or still) pending; no other detach can start until it is
          // finalized, so leave the rest for the next run.
          skippedDueToLockTimeout.push(child);
          break;
        }
        throw err;
      }
      await sessionClient.query(`DROP TABLE IF EXISTS "${schema}"."${child}"`);
      detached.push(child);
    }
  } finally {
    await sessionClient.query('RESET lock_timeout');
    await sessionClient.query('RESET statement_timeout');
  }

  // Clock samples below the retention horizon can never matter again (keeps the table tiny).
  await sessionClient.query(
    `DELETE FROM "${schema}"."sinval_txid_clock" WHERE next_txid < $1::xid8`,
    [minRetainedTxid.toString()],
  );

  return { detached, skippedDueToLockTimeout, minRetainedTxid };
}
