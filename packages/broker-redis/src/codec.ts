import {
  formatPgSnapshot,
  isSnapshotLeq,
  isVisibleInSnapshot,
  parsePgSnapshot,
  type PgSnapshot,
  type SinvalOutboxRow,
} from '@sinvaljs/core';
import type { SinvalTick } from '@sinvaljs/pg';

/** Version of the stream entry format. A subscriber treats any other version as malformed. */
export const SINVAL_STREAM_FORMAT = '1';

/**
 * One relay step as a stream entry.
 *
 * `index` numbers the steps of one tick `(prev, cur]` from 0, so a subscriber can tell a complete
 * tick from one with entries missing (trimmed, or lost with a crashed leader).
 */
export interface SinvalStreamStep {
  readonly step: SinvalTick;
  readonly index: number;
}

type RowTuple = [string, string, string, string, string, string | null];

const KIND_CODE = { control: 'c', page: 'p', resync_required: 'r' } as const;

/** Encode a step as the flat field/value list `XADD` takes. */
export function encodeStreamStep(step: SinvalTick, index: number): string[] {
  const fields = [
    'v',
    SINVAL_STREAM_FORMAT,
    'k',
    KIND_CODE[step.kind],
    'p',
    formatPgSnapshot(step.prevSnapshot),
    'c',
    formatPgSnapshot(step.curSnapshot),
    'i',
    String(index),
  ];
  switch (step.kind) {
    case 'control':
    case 'page': {
      const rows: RowTuple[] = step.rows.map((r) => [
        r.txid.toString(),
        r.seq.toString(),
        r.tenantId,
        r.scopeKey,
        r.eventType,
        r.entityId,
      ]);
      fields.push('r', JSON.stringify(rows));
      if (step.kind === 'page') {
        fields.push('f', step.final ? '1' : '0');
      }
      break;
    }
    case 'resync_required':
      fields.push('m', step.minRetainedTxid.toString());
      break;
  }
  return fields;
}

const DIGITS = /^\d{1,20}$/;

function bigintField(value: unknown): bigint | null {
  return typeof value === 'string' && DIGITS.test(value) ? BigInt(value) : null;
}

function parseRows(raw: string | undefined, prev: PgSnapshot, cur: PgSnapshot) {
  if (raw === undefined) {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return null;
  }
  if (!Array.isArray(parsed)) {
    return null;
  }
  const rows: SinvalOutboxRow[] = [];
  for (const item of parsed as unknown[]) {
    if (!Array.isArray(item) || item.length !== 6) {
      return null;
    }
    const [txidRaw, seqRaw, tenantId, scopeKey, eventType, entityId] = item as unknown[];
    const txid = bigintField(txidRaw);
    const seq = bigintField(seqRaw);
    if (
      txid === null ||
      seq === null ||
      typeof tenantId !== 'string' ||
      typeof scopeKey !== 'string' ||
      typeof eventType !== 'string' ||
      (entityId !== null && typeof entityId !== 'string')
    ) {
      return null;
    }
    // A relay row is committed in `cur` and was not yet in `prev`; anything else is not a row of
    // this tick.
    if (!isVisibleInSnapshot(txid, cur) || isVisibleInSnapshot(txid, prev)) {
      return null;
    }
    rows.push({ txid, seq, tenantId, scopeKey, eventType, entityId });
  }
  return rows;
}

/**
 * Decode a stream entry's field/value list. Returns null for anything that is not a well-formed
 * step of this format version; the subscriber then refills from PostgreSQL instead of trusting it.
 */
export function decodeStreamStep(fieldList: readonly unknown[]): SinvalStreamStep | null {
  if (fieldList.length % 2 !== 0) {
    return null;
  }
  const f = new Map<string, string>();
  for (let i = 0; i < fieldList.length; i += 2) {
    const key = fieldList[i];
    const value = fieldList[i + 1];
    if (typeof key !== 'string' || typeof value !== 'string') {
      return null;
    }
    f.set(key, value);
  }
  if (f.get('v') !== SINVAL_STREAM_FORMAT) {
    return null;
  }
  let prev: PgSnapshot;
  let cur: PgSnapshot;
  try {
    prev = parsePgSnapshot(f.get('p') ?? '');
    cur = parsePgSnapshot(f.get('c') ?? '');
  } catch {
    return null;
  }
  const indexRaw = f.get('i') ?? '';
  if (!/^\d{1,9}$/.test(indexRaw) || !isSnapshotLeq(prev, cur)) {
    return null;
  }
  const index = Number(indexRaw);

  switch (f.get('k') ?? '') {
    case 'c': {
      const rows = parseRows(f.get('r'), prev, cur);
      return rows === null
        ? null
        : { index, step: { kind: 'control', prevSnapshot: prev, curSnapshot: cur, rows } };
    }
    case 'p': {
      const rows = parseRows(f.get('r'), prev, cur);
      const final = f.get('f');
      if (rows === null || (final !== '0' && final !== '1')) {
        return null;
      }
      return {
        index,
        step: { kind: 'page', prevSnapshot: prev, curSnapshot: cur, rows, final: final === '1' },
      };
    }
    case 'r': {
      const minRetainedTxid = bigintField(f.get('m'));
      return minRetainedTxid === null
        ? null
        : {
            index,
            step: {
              kind: 'resync_required',
              prevSnapshot: prev,
              curSnapshot: cur,
              minRetainedTxid,
            },
          };
    }
    default:
      return null;
  }
}

/** True for the step that completes a tick: its final page, or a `resync_required`. */
export function completesTick(step: SinvalTick): boolean {
  return step.kind === 'resync_required' || (step.kind === 'page' && step.final);
}
