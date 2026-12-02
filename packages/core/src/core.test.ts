import { describe, expect, it } from 'vitest';
import { z } from 'zod';
import {
  SINVAL_RESYNC_EVENT,
  SinvalContractError,
  SinvalCursorError,
  cursorXmin,
  decodeCursor,
  defineSinvalContract,
  encodeCursor,
  encodeScopeKey,
  formatPgSnapshot,
  formatSseFrame,
  isSnapshotLeq,
  isVisibleInSnapshot,
  parsePgSnapshot,
  parseSseFrame,
  snapshotsEqual,
} from './index.js';

describe('@sinval/core snapshot & cursor codec', () => {
  it('parses and formats pg_snapshot strings with and without xip entries', () => {
    const empty = parsePgSnapshot('100:100:');
    expect(empty).toEqual({ xmin: 100n, xmax: 100n, xip: [] });
    expect(formatPgSnapshot(empty)).toBe('100:100:');

    const active = parsePgSnapshot('100:106:100,103,105');
    expect(active).toEqual({ xmin: 100n, xmax: 106n, xip: [100n, 103n, 105n] });
    expect(formatPgSnapshot(active)).toBe('100:106:100,103,105');
  });

  it('rejects malformed, out-of-range, or unsorted pg_snapshot values', () => {
    expect(() => parsePgSnapshot('100:105')).toThrow(SinvalCursorError);
    expect(() => parsePgSnapshot('106:105:')).toThrow(SinvalCursorError);
    expect(() => parsePgSnapshot('-1:10:')).toThrow(SinvalCursorError);
    expect(() => parsePgSnapshot('100:105:99')).toThrow(SinvalCursorError);
    expect(() => parsePgSnapshot('100:105:105')).toThrow(SinvalCursorError);
    expect(() => parsePgSnapshot('100:105:103,101')).toThrow(SinvalCursorError);
    expect(() => parsePgSnapshot('100:105:102,102')).toThrow(SinvalCursorError);
  });

  it('evaluates pg_visible_in_snapshot semantics accurately', () => {
    const snap = parsePgSnapshot('100:106:100,103,105');
    expect(isVisibleInSnapshot(99n, snap)).toBe(true);
    expect(isVisibleInSnapshot(100n, snap)).toBe(false);
    expect(isVisibleInSnapshot(101n, snap)).toBe(true);
    expect(isVisibleInSnapshot(102n, snap)).toBe(true);
    expect(isVisibleInSnapshot(103n, snap)).toBe(false);
    expect(isVisibleInSnapshot(104n, snap)).toBe(true);
    expect(isVisibleInSnapshot(105n, snap)).toBe(false);
    expect(isVisibleInSnapshot(106n, snap)).toBe(false);
    expect(isVisibleInSnapshot(200n, snap)).toBe(false);
  });

  it('checks snapshot partial order (SnapshotLeq)', () => {
    const s1 = parsePgSnapshot('100:105:100,103');
    const s2 = parsePgSnapshot('103:106:103'); // tx 100 committed, tx 105 allocated & committed
    expect(isSnapshotLeq(s1, s2)).toBe(true);
    expect(isSnapshotLeq(s2, s1)).toBe(false);
    expect(isSnapshotLeq(s1, s1)).toBe(true);
    expect(snapshotsEqual(s1, parsePgSnapshot('100:105:100,103'))).toBe(true);
    expect(snapshotsEqual(s1, s2)).toBe(false);

    // Same xmax, but sA saw tx 102 committed while sB still has tx 102 active -> not Leq
    const sA = parsePgSnapshot('100:105:100');
    const sB = parsePgSnapshot('100:105:100,102');
    expect(isSnapshotLeq(sA, sB)).toBe(false);
    expect(isSnapshotLeq(sB, sA)).toBe(true);
  });

  it('encodes v1 cursors and falls back to v1x when xip exceeds maxBytes', () => {
    const small = parsePgSnapshot('500:505:500,502');
    const encoded = encodeCursor(small);
    expect(encoded).toBe('v1:500:505:500,502');
    expect(decodeCursor(encoded)).toEqual({ kind: 'v1', snapshot: small });
    expect(cursorXmin(decodeCursor(encoded))).toBe(500n);

    // Force byte-cap overflow with a tight budget
    const compact = encodeCursor(small, 12);
    expect(compact).toBe('v1x:500');
    expect(decodeCursor(compact)).toEqual({ kind: 'v1x', xmin: 500n });
    expect(cursorXmin(decodeCursor(compact))).toBe(500n);

    expect(() => decodeCursor('v2:500')).toThrow(SinvalCursorError);
    expect(() => decodeCursor('v1x:abc')).toThrow(SinvalCursorError);
  });
});

describe('@sinval/core contract DSL', () => {
  const contract = defineSinvalContract({
    scopes: {
      workspace: z.object({ workspaceId: z.string().uuid() }),
      item: z.object({ workspaceId: z.string().min(1), itemId: z.string().min(1) }),
    },
    events: {
      'reviewItem.changed': { scope: 'workspace', hasEntityId: true },
      'workspace.settingsChanged': { scope: 'workspace' },
    },
  });

  it('encodes scope keys deterministically with URL-safe escaping', () => {
    const key1 = encodeScopeKey('item', { workspaceId: 'a=b&c', itemId: '1:2' });
    const key2 = encodeScopeKey('item', { itemId: '1:2', workspaceId: 'a=b&c' });
    expect(key1).toBe(key2);
    expect(key1).toBe('item:itemId=1%3A2&workspaceId=a%3Db%26c');
  });

  it('validates contentless emits and enforces hasEntityId', () => {
    const wsId = '11111111-1111-4111-8111-111111111111';
    const emitted = contract.validateEmit('reviewItem.changed', {
      scope: { workspaceId: wsId },
      entityId: '22222222-2222-4222-8222-222222222222',
    });
    expect(emitted.scopeKey).toBe(`workspace:workspaceId=${wsId}`);
    expect(emitted.entityId).toBe('22222222-2222-4222-8222-222222222222');

    // Disallows entityId when event did not opt into hasEntityId
    expect(() =>
      contract.validateEmit('workspace.settingsChanged', {
        scope: { workspaceId: wsId },
        entityId: 'unexpected',
      }),
    ).toThrow(SinvalContractError);

    // Rejects CR/LF injection in entityId
    expect(() =>
      contract.validateEmit('reviewItem.changed', {
        scope: { workspaceId: wsId },
        entityId: 'id\nevent: fake',
      }),
    ).toThrow(SinvalContractError);
  });

  it('rejects reserved sinval.* event names and invalid scope references', () => {
    expect(() =>
      defineSinvalContract({
        scopes: { workspace: z.object({ id: z.string() }) },
        events: { 'sinval.custom': { scope: 'workspace' } },
      }),
    ).toThrow(SinvalContractError);
  });
});

describe('@sinval/core SSE wire framing', () => {
  it('round-trips hint, resync_required, and heartbeat frames', () => {
    const hintFrame = {
      kind: 'hint' as const,
      id: 'v1:100:105:100',
      hint: {
        scopeKey: 'workspace:workspaceId=abc',
        eventType: 'reviewItem.changed',
        entityId: 'ent-1',
      },
    };
    const rawHint = formatSseFrame(hintFrame);
    expect(parseSseFrame(rawHint)).toEqual(hintFrame);

    const resyncFrame = {
      kind: 'resync_required' as const,
      id: 'v1:200:200:',
      reason: 'retention_expired' as const,
      scopes: ['workspace:workspaceId=abc'],
    };
    const rawResync = formatSseFrame(resyncFrame);
    expect(rawResync).toContain(`event: ${SINVAL_RESYNC_EVENT}`);
    expect(parseSseFrame(rawResync)).toEqual(resyncFrame);

    expect(parseSseFrame(formatSseFrame({ kind: 'heartbeat', id: 'v1:1:1:' }))).toEqual({
      kind: 'heartbeat',
      id: 'v1:1:1:',
    });
    expect(parseSseFrame(formatSseFrame({ kind: 'heartbeat' }))).toEqual({ kind: 'heartbeat' });
  });

  it('rejects line-break injection in SSE ids', () => {
    expect(() =>
      formatSseFrame({
        kind: 'heartbeat',
        id: 'v1:1:1:\nevent: injected',
      }),
    ).toThrow();
  });
});
