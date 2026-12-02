import {
  SinvalCursorError,
  formatPgSnapshot,
  isSnapshotLeq,
  parsePgSnapshot,
  snapshotsEqual,
  type PgSnapshot,
} from './snapshot.js';

/**
 * Response header carrying the epoch of the data in an HTTP response (ADR-005). Browsers only
 * expose it cross-origin if it is listed in `Access-Control-Expose-Headers`.
 */
export const SINVAL_EPOCH_HEADER = 'x-sinval-epoch';

/** Epochs larger than this are not sent; the response is then simply unfenced. */
export const MAX_EPOCH_BYTES = 2048;

/**
 * Largest number of transaction ids `withVisibleTxid` will add to `xip` when it has to raise
 * `xmax` past a writer's own txid. Beyond this the epoch is dropped rather than made large.
 */
export const MAX_EPOCH_XIP_EXTENSION = 256;

/**
 * Where `a` stands relative to `b` in the snapshot partial order:
 * `older` means everything visible in `a` is visible in `b` and `b` sees more; `concurrent` means
 * each sees a transaction the other does not.
 */
export type SnapshotOrder = 'equal' | 'older' | 'newer' | 'concurrent';

/**
 * Same visible set, canonical form: in-progress ids directly below `xmax` are folded into a lower
 * `xmax`, and `xmin` is the lowest remaining in-progress id (or `xmax` if none). Two snapshots
 * with the same visible set then have the same encoding, and `isSnapshotLeq`, which compares
 * `xmin` and `xmax` directly, is exact. PostgreSQL's own snapshots are not always canonical: a
 * writer's snapshot can report its own txid as `xmin` without listing it in `xip`.
 */
export function canonicalSnapshot(snap: PgSnapshot): PgSnapshot {
  let xmax = snap.xmax;
  let end = snap.xip.length;
  while (end > 0 && snap.xip[end - 1] === xmax - 1n) {
    end -= 1;
    xmax -= 1n;
  }
  const xip = end === snap.xip.length ? snap.xip : snap.xip.slice(0, end);
  const xmin = xip.length > 0 ? xip[0]! : xmax;
  return xmin === snap.xmin && xmax === snap.xmax && xip === snap.xip ? snap : { xmin, xmax, xip };
}

export function compareSnapshots(a: PgSnapshot, b: PgSnapshot): SnapshotOrder {
  const ca = canonicalSnapshot(a);
  const cb = canonicalSnapshot(b);
  if (snapshotsEqual(ca, cb)) {
    return 'equal';
  }
  const aLeqB = isSnapshotLeq(ca, cb);
  const bLeqA = isSnapshotLeq(cb, ca);
  if (aLeqB && bLeqA) {
    // Same visible set, different encodings (e.g. trailing xip entries just below xmax).
    return 'equal';
  }
  if (aLeqB) {
    return 'older';
  }
  if (bLeqA) {
    return 'newer';
  }
  return 'concurrent';
}

/**
 * The snapshot that sees everything `snap` sees plus `txid`.
 *
 * A writing transaction's own snapshot treats its own txid as in progress (PostgreSQL even
 * reports an `xmax` equal to it), yet the data it returns includes its writes. Its epoch is
 * therefore its snapshot with its own txid made visible. Raising `xmax` past the txid lists every
 * id in between as in progress, so nothing else becomes visible. Returns null if that would add
 * more than `MAX_EPOCH_XIP_EXTENSION` ids.
 */
export function withVisibleTxid(snap: PgSnapshot, txid: bigint): PgSnapshot | null {
  const base = canonicalSnapshot(snap);
  if (txid < base.xmax) {
    return canonicalSnapshot({ ...base, xip: base.xip.filter((x) => x !== txid) });
  }
  if (txid - base.xmax > BigInt(MAX_EPOCH_XIP_EXTENSION)) {
    return null;
  }
  const xip = [...base.xip];
  for (let x = base.xmax; x < txid; x++) {
    xip.push(x);
  }
  return canonicalSnapshot({ xmin: base.xmin, xmax: txid + 1n, xip });
}

/** Encode an epoch for the `X-Sinval-Epoch` header, or null if it would exceed `MAX_EPOCH_BYTES`. */
export function encodeEpoch(snap: PgSnapshot): string | null {
  const encoded = `e1:${formatPgSnapshot(snap)}`;
  return encoded.length <= MAX_EPOCH_BYTES ? encoded : null;
}

/** Decode an `X-Sinval-Epoch` value. Throws `SinvalCursorError` on anything malformed. */
export function decodeEpoch(raw: string): PgSnapshot {
  if (raw.length > MAX_EPOCH_BYTES) {
    throw new SinvalCursorError(`Epoch exceeds ${MAX_EPOCH_BYTES} bytes.`);
  }
  if (!raw.startsWith('e1:')) {
    throw new SinvalCursorError(`Unsupported sinval epoch: "${raw.slice(0, 32)}"`);
  }
  return parsePgSnapshot(raw.slice(3));
}
