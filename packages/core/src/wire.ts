import { SINVAL_RESYNC_EVENT, SINVAL_REVOKE_EVENT } from './contract.js';

/**
 * `scopeKey` value for a revocation that removes every scope a principal holds in a tenant
 * (for example when the user is removed from the tenant).
 */
export const SINVAL_ALL_SCOPES = '*' as const;

/** Event types under the reserved `sinval.` prefix are internal control rows, never hints. */
export function isControlEventType(eventType: string): boolean {
  return eventType.startsWith('sinval.');
}

export interface SinvalOutboxRow {
  readonly txid: bigint;
  readonly seq: bigint;
  readonly tenantId: string;
  readonly scopeKey: string;
  readonly eventType: string;
  readonly entityId: string | null;
}

export interface SinvalWireHint {
  readonly scopeKey: string;
  readonly eventType: string;
  readonly entityId: string | null;
}

export type SinvalSseFrame =
  | {
      readonly kind: 'hint';
      readonly id: string;
      readonly hint: SinvalWireHint;
    }
  | {
      readonly kind: 'resync_required';
      readonly id: string;
      readonly reason: 'retention_expired' | 'broker_gap' | 'manual';
      readonly scopes?: readonly string[];
    }
  | {
      /**
       * The server removed these scopes from the subscription after a `sinval.revoked` control
       * event. The client should drop cached data for them; the connection closes if no scope
       * remains.
       */
      readonly kind: 'revoked';
      /** Usually absent: a revocation does not move the client's cursor. */
      readonly id?: string;
      readonly scopes: readonly string[];
    }
  | {
      readonly kind: 'heartbeat';
      readonly id?: string;
    };

function assertNoLineBreaks(value: string, field: string): void {
  if (/[\r\n]/.test(value)) {
    throw new Error(`SSE field "${field}" must not contain line breaks.`);
  }
}

/**
 * Format a `SinvalSseFrame` as an RFC 8895 / WHATWG Server-Sent Events message.
 */
export function formatSseFrame(frame: SinvalSseFrame): string {
  switch (frame.kind) {
    case 'heartbeat': {
      if (frame.id !== undefined) {
        assertNoLineBreaks(frame.id, 'id');
        return `id: ${frame.id}\n: heartbeat\n\n`;
      }
      return `: heartbeat\n\n`;
    }
    case 'hint': {
      assertNoLineBreaks(frame.id, 'id');
      // Control rows (e.g. `sinval.revoked`, whose entityId is a principal ID) are consumed by the
      // hub and must never be fanned out to browsers as ordinary hints.
      if (isControlEventType(frame.hint.eventType)) {
        throw new Error(
          `Refusing to send control event "${frame.hint.eventType}" as a hint frame.`,
        );
      }
      const data = JSON.stringify({
        scopeKey: frame.hint.scopeKey,
        eventType: frame.hint.eventType,
        ...(frame.hint.entityId !== null ? { entityId: frame.hint.entityId } : {}),
      });
      return `id: ${frame.id}\nevent: hint\ndata: ${data}\n\n`;
    }
    case 'resync_required': {
      assertNoLineBreaks(frame.id, 'id');
      const data = JSON.stringify({
        reason: frame.reason,
        ...(frame.scopes !== undefined ? { scopes: frame.scopes } : {}),
      });
      return `id: ${frame.id}\nevent: ${SINVAL_RESYNC_EVENT}\ndata: ${data}\n\n`;
    }
    case 'revoked': {
      let idLine = '';
      if (frame.id !== undefined) {
        assertNoLineBreaks(frame.id, 'id');
        idLine = `id: ${frame.id}\n`;
      }
      return `${idLine}event: ${SINVAL_REVOKE_EVENT}\ndata: ${JSON.stringify({ scopes: frame.scopes })}\n\n`;
    }
  }
}

function parseStringArray(value: unknown, what: string): string[] {
  if (!Array.isArray(value)) {
    throw new Error(`Invalid ${what}: expected an array of strings.`);
  }
  return value.map((s) => {
    if (typeof s !== 'string') {
      throw new Error(`Invalid ${what} entry.`);
    }
    return s;
  });
}

/**
 * Parse a single raw SSE event block (delimited by `\n\n`) into a `SinvalSseFrame`,
 * or return `null` for comment-only frames without a recognizable event.
 */
export function parseSseFrame(block: string): SinvalSseFrame | null {
  let id: string | undefined;
  let eventName = 'message';
  const dataLines: string[] = [];
  let sawHeartbeatComment = false;

  for (const rawLine of block.split(/\r?\n/)) {
    if (rawLine === '') {
      continue;
    }
    if (rawLine.startsWith(':')) {
      if (rawLine.slice(1).trim() === 'heartbeat') {
        sawHeartbeatComment = true;
      }
      continue;
    }
    const colonIdx = rawLine.indexOf(':');
    const field = colonIdx === -1 ? rawLine : rawLine.slice(0, colonIdx);
    let value = colonIdx === -1 ? '' : rawLine.slice(colonIdx + 1);
    if (value.startsWith(' ')) {
      value = value.slice(1);
    }
    if (field === 'id') {
      id = value;
    } else if (field === 'event') {
      eventName = value;
    } else if (field === 'data') {
      dataLines.push(value);
    }
  }

  if (dataLines.length === 0) {
    if (sawHeartbeatComment) {
      return id !== undefined ? { kind: 'heartbeat', id } : { kind: 'heartbeat' };
    }
    return null;
  }

  const parsed: unknown = JSON.parse(dataLines.join('\n'));
  if (typeof parsed !== 'object' || parsed === null) {
    throw new Error(`Invalid JSON object payload on "${eventName}" frame.`);
  }
  const obj = parsed as Record<string, unknown>;

  if (eventName === SINVAL_REVOKE_EVENT) {
    const scopes = parseStringArray(obj.scopes, 'revoked scopes');
    return id !== undefined ? { kind: 'revoked', id, scopes } : { kind: 'revoked', scopes };
  }

  if (id === undefined) {
    throw new Error(`Missing SSE id on "${eventName}" frame.`);
  }

  if (eventName === 'hint') {
    if (typeof obj.scopeKey !== 'string' || typeof obj.eventType !== 'string') {
      throw new Error('Invalid hint frame: missing string scopeKey or eventType.');
    }
    const entityId =
      obj.entityId === undefined || obj.entityId === null
        ? null
        : typeof obj.entityId === 'string'
          ? obj.entityId
          : (() => {
              throw new Error('Invalid hint frame: entityId must be a string.');
            })();
    return {
      kind: 'hint',
      id,
      hint: { scopeKey: obj.scopeKey, eventType: obj.eventType, entityId },
    };
  }

  if (eventName === SINVAL_RESYNC_EVENT) {
    const reason = obj.reason;
    if (reason !== 'retention_expired' && reason !== 'broker_gap' && reason !== 'manual') {
      throw new Error(`Invalid resync_required reason: ${String(reason)}`);
    }
    return obj.scopes !== undefined
      ? {
          kind: 'resync_required',
          id,
          reason,
          scopes: parseStringArray(obj.scopes, 'resync_required scopes'),
        }
      : { kind: 'resync_required', id, reason };
  }

  return null;
}

/**
 * Build the SSE frames for one page of a snapshot-diff tick or replay (ADR-002, "Per-frame cursor
 * rule").
 *
 * A tick moves a subscriber from cursor `prev` to cursor `cur`, but may carry many hints and may be
 * split into several pages. If every frame carried `cur`, a client that disconnected after the
 * first frame would resume from `cur` and silently skip the rest. So every frame carries `prev`,
 * except the last frame of the final page, which carries `cur`. A disconnect mid-tick therefore
 * replays the whole tick from `prev`: duplicates are possible, losses are not. Invalidation hints
 * are idempotent, so duplicates only cost an extra (coalesced) refetch.
 */
export function hintFramesForPage(
  hints: readonly SinvalWireHint[],
  cursors: { readonly prev: string; readonly cur: string },
  finalPage: boolean,
): SinvalSseFrame[] {
  const frames: SinvalSseFrame[] = hints.map((hint) => ({ kind: 'hint', id: cursors.prev, hint }));
  if (!finalPage) {
    return frames;
  }
  const last = frames.at(-1);
  if (last === undefined) {
    // Nothing to deliver, but the cursor still advances.
    return [{ kind: 'heartbeat', id: cursors.cur }];
  }
  frames[frames.length - 1] = { ...last, id: cursors.cur };
  return frames;
}
