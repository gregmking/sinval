import {
  cursorXmin,
  formatPgSnapshot,
  parsePgSnapshot,
  type PgSnapshot,
  type SinvalCursor,
  type SinvalOutboxRow,
} from '@sinvaljs/core';
import type { QueryExecutor } from './executor.js';
import { assertValidIdent } from './schema.js';

/**
 * Which outbox rows a diff reads: `'hints'` (ordinary events), `'control'` (reserved `sinval.*`
 * events such as revocations), or `'all'` (default).
 */
export type DiffRowKind = 'all' | 'hints' | 'control';

export interface ReplayFilter {
  readonly schema?: string;
  readonly tenantId?: string;
  readonly scopeKeys?: readonly string[];
  readonly rowKind?: DiffRowKind;
}

/** SQL LIKE pattern for reserved control event types (`isControlEventType` in @sinvaljs/core). */
const CONTROL_EVENT_LIKE = 'sinval.%';

export interface PageOptions {
  /** Maximum rows per page. Defaults to 1000. */
  readonly pageSize?: number;
}

/** Exclusive keyset position inside one `(from, cur)` diff, ordered by `(txid, seq)`. */
export interface DiffPosition {
  readonly txid: bigint;
  readonly seq: bigint;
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

/** One step of a streamed replay (see `streamReplayFromCursor`). */
export type ReplayStep =
  | {
      readonly kind: 'page';
      readonly snapshot: PgSnapshot;
      readonly rows: readonly SinvalOutboxRow[];
    }
  | {
      /** All pages were read and the retention horizon held: the client may advance to `snapshot`. */
      readonly kind: 'complete';
      readonly snapshot: PgSnapshot;
    }
  | {
      readonly kind: 'resync_required';
      readonly reason: 'retention_expired';
      readonly snapshot: PgSnapshot;
      readonly minRetainedTxid: bigint;
    };

export const DEFAULT_PAGE_SIZE = 1000;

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

function resolvePageSize(options: PageOptions): number {
  const pageSize = options.pageSize ?? DEFAULT_PAGE_SIZE;
  if (!Number.isInteger(pageSize) || pageSize < 1) {
    throw new Error('pageSize must be a positive integer.');
  }
  return pageSize;
}

export async function getCurrentSnapshot(executor: QueryExecutor): Promise<PgSnapshot> {
  const res = await executor.query<{ snap: string }>(`SELECT pg_current_snapshot()::text AS snap`);
  return parsePgSnapshot(res.rows[0]!.snap);
}

export async function readMinRetainedTxid(
  executor: QueryExecutor,
  schemaName = 'public',
): Promise<bigint> {
  const schema = assertValidIdent(schemaName, 'schema name');
  const res = await executor.query<{ min_retained_txid: string }>(
    `SELECT min_retained_txid::text AS min_retained_txid FROM "${schema}"."sinval_meta" WHERE id = 1`,
  );
  const row = res.rows[0];
  if (!row) {
    throw new Error(`sinval_meta singleton row missing in schema "${schema}".`);
  }
  return BigInt(row.min_retained_txid);
}

/**
 * Read one page of rows that became visible between cursor `from` and snapshot `cur`, ordered by
 * `(txid, seq)` and strictly after `after`.
 *
 * - `v1` cursor: PgQ-style snapshot diff, rows visible in `cur` but not in `from` (exactly once).
 * - `v1x` cursor: every row with `txid >= xmin` visible in `cur` (at-least-once fallback).
 *
 * The set is fixed by `(from, cur)`, so keyset pagination over `(txid, seq)` is stable.
 */
export async function readDiffPage(
  executor: QueryExecutor,
  from: SinvalCursor,
  cur: PgSnapshot,
  options: ReplayFilter & PageOptions & { readonly after?: DiffPosition } = {},
): Promise<SinvalOutboxRow[]> {
  const schema = assertValidIdent(options.schema ?? 'public', 'schema name');
  const pageSize = resolvePageSize(options);
  const params: unknown[] = [formatPgSnapshot(cur)];
  const clauses = [
    `txid < pg_snapshot_xmax($1::pg_snapshot)`,
    `pg_visible_in_snapshot(txid, $1::pg_snapshot)`,
  ];

  if (from.kind === 'v1') {
    params.push(formatPgSnapshot(from.snapshot));
    const p = `$${params.length}::pg_snapshot`;
    clauses.push(`txid >= pg_snapshot_xmin(${p})`, `NOT pg_visible_in_snapshot(txid, ${p})`);
  } else {
    params.push(from.xmin.toString());
    clauses.push(`txid >= $${params.length}::xid8`);
  }

  if (options.after !== undefined) {
    params.push(options.after.txid.toString(), options.after.seq.toString());
    clauses.push(`(txid, seq) > ($${params.length - 1}::xid8, $${params.length}::bigint)`);
  }
  if (options.tenantId !== undefined) {
    params.push(options.tenantId);
    clauses.push(`tenant_id = $${params.length}`);
  }
  if (options.rowKind === 'hints' || options.rowKind === 'control') {
    params.push(CONTROL_EVENT_LIKE);
    clauses.push(
      `event_type ${options.rowKind === 'hints' ? 'NOT LIKE' : 'LIKE'} $${params.length}`,
    );
  }
  if (options.scopeKeys !== undefined) {
    if (options.scopeKeys.length === 0) {
      return [];
    }
    params.push([...options.scopeKeys]);
    clauses.push(`scope_key = ANY($${params.length}::text[])`);
  }
  params.push(pageSize);

  // ORDER BY must name the table's columns (`o.`), not the `::text` output aliases: ordering by
  // the aliases sorts as text ('10' < '9'), which disagrees with the numeric keyset predicate and
  // makes pagination skip rows.
  const res = await executor.query<RawOutboxRow>(
    `SELECT o.txid::text AS txid, o.seq::text AS seq, o.tenant_id, o.scope_key, o.event_type, o.entity_id
     FROM "${schema}"."sinval_outbox" o
     WHERE ${clauses.join(' AND ')}
     ORDER BY o.txid ASC, o.seq ASC
     LIMIT $${params.length}`,
    params,
  );
  return res.rows.map(mapRow);
}

/**
 * Iterate every row that became visible between `from` and `cur`, one bounded page at a time,
 * so catching up after a long outage never loads the whole backlog into memory.
 */
export async function* iterateDiff(
  executor: QueryExecutor,
  from: SinvalCursor,
  cur: PgSnapshot,
  options: ReplayFilter & PageOptions = {},
): AsyncGenerator<SinvalOutboxRow[], void, undefined> {
  const pageSize = resolvePageSize(options);
  let after: DiffPosition | undefined;
  for (;;) {
    const rows = await readDiffPage(executor, from, cur, {
      ...options,
      pageSize,
      ...(after !== undefined ? { after } : {}),
    });
    if (rows.length > 0) {
      yield rows;
    }
    if (rows.length < pageSize) {
      return;
    }
    const last = rows.at(-1)!;
    after = { txid: last.txid, seq: last.seq };
  }
}

/**
 * PgQ-style snapshot-diff query (ADR-002): every committed row visible in `cur` that was NOT
 * visible in `prev`, ordered by `(txid, seq)`. Reads all pages; prefer `iterateDiff` for
 * unbounded ranges.
 */
export async function readSnapshotDiff(
  executor: QueryExecutor,
  prev: PgSnapshot,
  cur: PgSnapshot,
  filter: ReplayFilter & PageOptions = {},
): Promise<SinvalOutboxRow[]> {
  const rows: SinvalOutboxRow[] = [];
  for await (const page of iterateDiff(executor, { kind: 'v1', snapshot: prev }, cur, filter)) {
    rows.push(...page);
  }
  return rows;
}

/**
 * Compact `v1x:<xmin>` fallback replay: all committed rows with `txid >= xmin` visible in `cur`.
 * May include already-delivered hints, which is safe for idempotent invalidation.
 */
export async function readXminReplay(
  executor: QueryExecutor,
  xmin: bigint,
  cur: PgSnapshot,
  filter: ReplayFilter & PageOptions = {},
): Promise<SinvalOutboxRow[]> {
  const rows: SinvalOutboxRow[] = [];
  for await (const page of iterateDiff(executor, { kind: 'v1x', xmin }, cur, filter)) {
    rows.push(...page);
  }
  return rows;
}

/**
 * Stream the hints a reconnecting client (`v1` or `v1x` cursor) missed.
 *
 * Retention is checked twice. Before reading, a cursor already behind `min_retained_txid` gets
 * `resync_required` immediately. After reading, the horizon is re-read: partition cleanup advances
 * `min_retained_txid` *before* detaching, so if a cleanup ran while the pages were being read and
 * moved the horizon past this cursor, some rows may have vanished mid-read and the result is
 * `resync_required` instead of a silently incomplete replay.
 *
 * Callers must not advance the client's cursor to `snapshot` until they see `complete`.
 *
 * `at` replays up to a snapshot the caller already took instead of the current one, so several
 * replays (for example control rows, then hints) cover exactly the same range.
 */
export async function* streamReplayFromCursor(
  executor: QueryExecutor,
  cursor: SinvalCursor,
  filter: ReplayFilter & PageOptions & { readonly at?: PgSnapshot } = {},
): AsyncGenerator<ReplayStep, void, undefined> {
  const schema = assertValidIdent(filter.schema ?? 'public', 'schema name');
  let cur: PgSnapshot;
  let minRetainedTxid: bigint;
  if (filter.at !== undefined) {
    cur = filter.at;
    minRetainedTxid = await readMinRetainedTxid(executor, schema);
  } else {
    const metaRes = await executor.query<{ snap: string; min_retained_txid: string }>(
      `SELECT pg_current_snapshot()::text AS snap,
              m.min_retained_txid::text AS min_retained_txid
       FROM "${schema}"."sinval_meta" m
       WHERE m.id = 1`,
    );
    const meta = metaRes.rows[0];
    if (!meta) {
      throw new Error(`sinval_meta singleton row missing in schema "${schema}".`);
    }
    cur = parsePgSnapshot(meta.snap);
    minRetainedTxid = BigInt(meta.min_retained_txid);
  }
  const fromXmin = cursorXmin(cursor);

  if (fromXmin < minRetainedTxid) {
    yield { kind: 'resync_required', reason: 'retention_expired', snapshot: cur, minRetainedTxid };
    return;
  }

  for await (const rows of iterateDiff(executor, cursor, cur, filter)) {
    yield { kind: 'page', snapshot: cur, rows };
  }

  minRetainedTxid = await readMinRetainedTxid(executor, schema);
  if (fromXmin < minRetainedTxid) {
    yield { kind: 'resync_required', reason: 'retention_expired', snapshot: cur, minRetainedTxid };
    return;
  }
  yield { kind: 'complete', snapshot: cur };
}

/**
 * Collecting wrapper around `streamReplayFromCursor`. Loads the whole replay into memory; use the
 * streaming form for unbounded catch-up.
 */
export async function replayFromCursor(
  executor: QueryExecutor,
  cursor: SinvalCursor,
  filter: ReplayFilter & PageOptions = {},
): Promise<CursorReplayResult> {
  const rows: SinvalOutboxRow[] = [];
  for await (const step of streamReplayFromCursor(executor, cursor, filter)) {
    if (step.kind === 'page') {
      rows.push(...step.rows);
    } else if (step.kind === 'resync_required') {
      return step;
    } else {
      return { kind: 'events', snapshot: step.snapshot, rows };
    }
  }
  throw new Error('streamReplayFromCursor ended without a terminal step.');
}
