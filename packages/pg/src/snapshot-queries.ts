import {
  cursorXmin,
  formatPgSnapshot,
  parsePgSnapshot,
  type PgSnapshot,
  type SinvalCursor,
  type SinvalOutboxRow,
} from '@sinval/core';
import { type QueryExecutor } from './executor.js';
import { assertValidIdent } from './schema.js';

export interface ReplayFilter {
  readonly schema?: string;
  readonly tenantId?: string;
  readonly scopeKeys?: readonly string[];
}

export type CursorReplayResult =
  | {
      readonly kind: 'events';
      readonly snapshot: PgSnapshot;
      readonly rows: readonly SinvalOutboxRow[];
    }
  | {
      readonly kind: 'resync_required';
      readonly reason: 'retention_expired';
      readonly snapshot: PgSnapshot;
      readonly minRetainedTxid: bigint;
    };

interface RawOutboxRow {
  txid: string;
  seq: string;
  tenant_id: string;
  scope_key: string;
  event_type: string;
  entity_id: string | null;
}

function mapRow(row: RawOutboxRow): SinvalOutboxRow {
  return {
    txid: BigInt(row.txid),
    seq: BigInt(row.seq),
    tenantId: row.tenant_id,
    scopeKey: row.scope_key,
    eventType: row.event_type,
    entityId: row.entity_id,
  };
}

export async function getCurrentSnapshot(executor: QueryExecutor): Promise<PgSnapshot> {
  const res = await executor.query<{ snap: string }>(`SELECT pg_current_snapshot()::text AS snap`);
  return parsePgSnapshot(res.rows[0]!.snap);
}

/**
 * PgQ-style snapshot-diff query (ADR-002): returns every committed row visible in
 * `cur` that was NOT visible in `prev`, ordered by `(txid, seq)`.
 *
 * `WHERE txid >= pg_snapshot_xmin($1) AND txid < pg_snapshot_xmax($2)` allows
 * PostgreSQL to prune older `xid8`-range partitions automatically.
 */
export async function readSnapshotDiff(
  executor: QueryExecutor,
  prev: PgSnapshot,
  cur: PgSnapshot,
  filter: ReplayFilter = {},
): Promise<SinvalOutboxRow[]> {
  const schema = assertValidIdent(filter.schema ?? 'public', 'schema name');
  const params: unknown[] = [formatPgSnapshot(prev), formatPgSnapshot(cur)];
  const clauses = [
    `txid >= pg_snapshot_xmin($1::pg_snapshot)`,
    `txid < pg_snapshot_xmax($2::pg_snapshot)`,
    `NOT pg_visible_in_snapshot(txid, $1::pg_snapshot)`,
    `pg_visible_in_snapshot(txid, $2::pg_snapshot)`,
  ];

  if (filter.tenantId !== undefined) {
    params.push(filter.tenantId);
    clauses.push(`tenant_id = $${params.length}`);
  }
  if (filter.scopeKeys !== undefined) {
    if (filter.scopeKeys.length === 0) {
      return [];
    }
    params.push([...filter.scopeKeys]);
    clauses.push(`scope_key = ANY($${params.length}::text[])`);
  }

  const res = await executor.query<RawOutboxRow>(
    `SELECT txid::text AS txid, seq::text AS seq, tenant_id, scope_key, event_type, entity_id
     FROM "${schema}"."sinval_outbox"
     WHERE ${clauses.join(' AND ')}
     ORDER BY txid ASC, seq ASC`,
    params,
  );
  return res.rows.map(mapRow);
}

/**
 * Compact `v1x:<xmin>` fallback replay query: returns all committed rows with
 * `txid >= xmin` visible in `cur`. May include a small set of already-delivered
 * hints, which is safe for idempotent invalidation.
 */
export async function readXminReplay(
  executor: QueryExecutor,
  xmin: bigint,
  cur: PgSnapshot,
  filter: ReplayFilter = {},
): Promise<SinvalOutboxRow[]> {
  const schema = assertValidIdent(filter.schema ?? 'public', 'schema name');
  const params: unknown[] = [xmin.toString(), formatPgSnapshot(cur)];
  const clauses = [
    `txid >= $1::xid8`,
    `txid < pg_snapshot_xmax($2::pg_snapshot)`,
    `pg_visible_in_snapshot(txid, $2::pg_snapshot)`,
  ];

  if (filter.tenantId !== undefined) {
    params.push(filter.tenantId);
    clauses.push(`tenant_id = $${params.length}`);
  }
  if (filter.scopeKeys !== undefined) {
    if (filter.scopeKeys.length === 0) {
      return [];
    }
    params.push([...filter.scopeKeys]);
    clauses.push(`scope_key = ANY($${params.length}::text[])`);
  }

  const res = await executor.query<RawOutboxRow>(
    `SELECT txid::text AS txid, seq::text AS seq, tenant_id, scope_key, event_type, entity_id
     FROM "${schema}"."sinval_outbox"
     WHERE ${clauses.join(' AND ')}
     ORDER BY txid ASC, seq ASC`,
    params,
  );
  return res.rows.map(mapRow);
}

/**
 * Replay missed hints for a reconnecting client cursor (`v1` or `v1x`), checking
 * `sinval_meta.min_retained_txid` first to return `resync_required` deterministically
 * if the cursor fell behind detached partitions.
 */
export async function replayFromCursor(
  executor: QueryExecutor,
  cursor: SinvalCursor,
  filter: ReplayFilter = {},
): Promise<CursorReplayResult> {
  const schema = assertValidIdent(filter.schema ?? 'public', 'schema name');
  const metaRes = await executor.query<{
    snap: string;
    min_retained_txid: string;
  }>(
    `SELECT pg_current_snapshot()::text AS snap,
            m.min_retained_txid::text AS min_retained_txid
     FROM "${schema}"."sinval_meta" m
     WHERE m.id = 1`,
  );
  const meta = metaRes.rows[0];
  if (!meta) {
    throw new Error(`sinval_meta singleton row missing in schema "${schema}".`);
  }

  const cur = parsePgSnapshot(meta.snap);
  const minRetainedTxid = BigInt(meta.min_retained_txid);

  if (cursorXmin(cursor) < minRetainedTxid) {
    return {
      kind: 'resync_required',
      reason: 'retention_expired',
      snapshot: cur,
      minRetainedTxid,
    };
  }

  const rows =
    cursor.kind === 'v1'
      ? await readSnapshotDiff(executor, cursor.snapshot, cur, filter)
      : await readXminReplay(executor, cursor.xmin, cur, filter);

  return { kind: 'events', snapshot: cur, rows };
}
