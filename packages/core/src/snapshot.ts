export interface PgSnapshot {
  readonly xmin: bigint;
  readonly xmax: bigint;
  readonly xip: readonly bigint[];
}

export type SinvalCursor =
  | { readonly kind: 'v1'; readonly snapshot: PgSnapshot }
  | { readonly kind: 'v1x'; readonly xmin: bigint };

export class SinvalCursorError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SinvalCursorError';
  }
}

const DECIMAL_UINT_RE = /^(?:0|[1-9][0-9]*)$/;

function parseUint64(raw: string, label: string): bigint {
  if (!DECIMAL_UINT_RE.test(raw)) {
    throw new SinvalCursorError(`Invalid ${label}: "${raw}"`);
  }
  const value = BigInt(raw);
  if (value > 0xffff_ffff_ffff_ffffn) {
    throw new SinvalCursorError(`${label} exceeds 64-bit unsigned range: "${raw}"`);
  }
  return value;
}

/**
 * Parse a PostgreSQL `pg_snapshot` text representation: `<xmin>:<xmax>:<xip1>,<xip2>,...`.
 */
export function parsePgSnapshot(raw: string): PgSnapshot {
  const parts = raw.split(':');
  if (parts.length !== 3) {
    throw new SinvalCursorError(`Invalid pg_snapshot format: "${raw}"`);
  }

  const xmin = parseUint64(parts[0]!, 'xmin');
  const xmax = parseUint64(parts[1]!, 'xmax');
  if (xmin > xmax) {
    throw new SinvalCursorError(`Invalid pg_snapshot: xmin (${xmin}) > xmax (${xmax})`);
  }

  const xipRaw = parts[2]!;
  if (xipRaw === '') {
    return { xmin, xmax, xip: [] };
  }

  const xipTokens = xipRaw.split(',');
  const xip: bigint[] = [];
  let prev: bigint | undefined;

  for (const token of xipTokens) {
    const id = parseUint64(token, 'xip entry');
    if (id < xmin || id >= xmax) {
      throw new SinvalCursorError(
        `Invalid pg_snapshot: xip entry ${id} outside [${xmin}, ${xmax})`,
      );
    }
    if (prev !== undefined && id <= prev) {
      throw new SinvalCursorError(
        `Invalid pg_snapshot: xip list must be strictly ascending (${prev}, ${id})`,
      );
    }
    xip.push(id);
    prev = id;
  }

  return { xmin, xmax, xip };
}

/**
 * Serialize a `PgSnapshot` into PostgreSQL's canonical `pg_snapshot` literal format.
 */
export function formatPgSnapshot(snap: PgSnapshot): string {
  return `${snap.xmin}:${snap.xmax}:${snap.xip.join(',')}`;
}

/**
 * Exact PostgreSQL `pg_visible_in_snapshot(txid, snap)` semantics.
 *
 * A transaction ID is visible in `snap` iff it is strictly below `snap.xmin`,
 * or strictly below `snap.xmax` and not listed as in-progress in `snap.xip`.
 */
export function isVisibleInSnapshot(txid: bigint, snap: PgSnapshot): boolean {
  if (txid < snap.xmin) {
    return true;
  }
  if (txid >= snap.xmax) {
    return false;
  }
  // Binary search over strictly ascending snap.xip
  let lo = 0;
  let hi = snap.xip.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const val = snap.xip[mid]!;
    if (val === txid) {
      return false;
    }
    if (val < txid) {
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return true;
}

/**
 * Partial order on snapshots: returns true iff every txid visible in `a` is
 * also visible in `b` (matching `SnapshotLeq(a, b)` in `spec/sinval.tla`).
 */
export function isSnapshotLeq(a: PgSnapshot, b: PgSnapshot): boolean {
  if (a.xmin > b.xmin || a.xmax > b.xmax) {
    return false;
  }
  for (const txid of b.xip) {
    if (txid < a.xmax && isVisibleInSnapshot(txid, a)) {
      return false;
    }
  }
  return true;
}

export function snapshotsEqual(a: PgSnapshot, b: PgSnapshot): boolean {
  if (a.xmin !== b.xmin || a.xmax !== b.xmax || a.xip.length !== b.xip.length) {
    return false;
  }
  for (let i = 0; i < a.xip.length; i++) {
    if (a.xip[i] !== b.xip[i]) {
      return false;
    }
  }
  return true;
}

export const DEFAULT_MAX_CURSOR_BYTES = 2048;
/** Upper bound accepted by `decodeCursor`, with headroom over the encoder's budget. */
export const MAX_ACCEPTED_CURSOR_BYTES = 4096;

/**
 * Encode a PostgreSQL snapshot as an SSE `Last-Event-ID` cursor.
 *
 * Uses `v1:<xmin>:<xmax>:<xip>` when within `maxBytes`; falls back to the
 * compact `v1x:<xmin>` cursor when an extreme spike of concurrent writers
 * pushes `xip` past the byte budget.
 */
export function encodeCursor(
  snap: PgSnapshot,
  maxBytes: number = DEFAULT_MAX_CURSOR_BYTES,
): string {
  const full = `v1:${formatPgSnapshot(snap)}`;
  // Cursors are pure ASCII, so string length equals byte length (no Node `Buffer`: core runs in browsers).
  if (full.length <= maxBytes) {
    return full;
  }
  return `v1x:${snap.xmin}`;
}

/**
 * Decode an SSE `Last-Event-ID` cursor back into a typed `SinvalCursor`.
 */
export function decodeCursor(
  raw: string,
  maxBytes: number = MAX_ACCEPTED_CURSOR_BYTES,
): SinvalCursor {
  // `Last-Event-ID` is client-controlled: bound it before parsing.
  if (raw.length > maxBytes) {
    throw new SinvalCursorError(`Cursor exceeds ${maxBytes} bytes.`);
  }
  if (raw.startsWith('v1:')) {
    return { kind: 'v1', snapshot: parsePgSnapshot(raw.slice(3)) };
  }
  if (raw.startsWith('v1x:')) {
    return { kind: 'v1x', xmin: parseUint64(raw.slice(4), 'v1x xmin') };
  }
  throw new SinvalCursorError(`Unsupported sinval cursor prefix: "${raw}"`);
}

/**
 * Extract the conservative `xmin` lower bound of any cursor (for retention checks).
 */
export function cursorXmin(cursor: SinvalCursor): bigint {
  return cursor.kind === 'v1' ? cursor.snapshot.xmin : cursor.xmin;
}
