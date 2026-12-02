import { encodeEpoch, parsePgSnapshot, withVisibleTxid } from '@sinvaljs/core';
import type { QueryExecutor } from './executor.js';

export interface SinvalEpochResult {
  /** Value for the `X-Sinval-Epoch` header, or null when no exact epoch exists (see `reason`). */
  readonly epoch: string | null;
  readonly reason: 'ok' | 'read_committed' | 'too_large';
}

/**
 * The epoch of the data a transaction reads and writes, for the `X-Sinval-Epoch` header (ADR-005).
 *
 * Call it inside the transaction that produced the response data, after its writes. The epoch is
 * the transaction's snapshot with its own txid (if it wrote anything) made visible: exactly the
 * set of transactions the response reflects.
 *
 * That is only exact when the snapshot is fixed for the whole transaction, i.e. under
 * `REPEATABLE READ` or `SERIALIZABLE`. Under `READ COMMITTED` every statement takes a new
 * snapshot, so no single epoch describes the data; this returns `epoch: null` rather than a
 * guess, and the response is simply not fenced. A wrong epoch is worse than none: claiming too
 * much lets a stale response win, claiming too little lets a fresh one lose.
 */
export async function readSinvalEpoch(tx: QueryExecutor): Promise<SinvalEpochResult> {
  const res = await tx.query<{ iso: string; snap: string; xid: string | null }>(
    `SELECT current_setting('transaction_isolation') AS iso,
            pg_current_snapshot()::text AS snap,
            pg_current_xact_id_if_assigned()::text AS xid`,
  );
  const row = res.rows[0]!;
  if (row.iso !== 'repeatable read' && row.iso !== 'serializable') {
    return { epoch: null, reason: 'read_committed' };
  }
  const snap = parsePgSnapshot(row.snap);
  const own = row.xid === null ? snap : withVisibleTxid(snap, BigInt(row.xid));
  const epoch = own === null ? null : encodeEpoch(own);
  return epoch === null ? { epoch: null, reason: 'too_large' } : { epoch, reason: 'ok' };
}
