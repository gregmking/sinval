import { SINVAL_RESYNC_EVENT } from './contract.js';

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
  }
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

  if (id === undefined) {
    throw new Error(`Missing SSE id on "${eventName}" frame.`);
  }

  const parsed: unknown = JSON.parse(dataLines.join('\n'));
  if (typeof parsed !== 'object' || parsed === null) {
    throw new Error(`Invalid JSON object payload on "${eventName}" frame.`);
  }
  const obj = parsed as Record<string, unknown>;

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
    const scopes = Array.isArray(obj.scopes)
      ? obj.scopes.map((s) => {
          if (typeof s !== 'string') {
            throw new Error('Invalid resync_required scopes entry.');
          }
          return s;
        })
      : undefined;
    return scopes !== undefined
      ? { kind: 'resync_required', id, reason, scopes }
      : { kind: 'resync_required', id, reason };
  }

  return null;
}
