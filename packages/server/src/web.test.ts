import { describe, expect, it } from 'vitest';
import {
  SINVAL_EPOCH_HEADER,
  SINVAL_REVOKE_EVENT,
  parsePgSnapshot,
  parseSseFrame,
  type SinvalOutboxRow,
} from '@sinvaljs/core';
import type { QueryExecutor } from '@sinvaljs/pg';
import {
  SinvalHub,
  applySinvalEpochHeader,
  createSinvalHandler,
  type SinvalHubEvent,
} from './index.js';

const snap = (n: number) => parsePgSnapshot(`${n}:${n}:`);

function fakeExecutor(snapshotStr = '10:10:'): QueryExecutor {
  return {
    query(text: string) {
      if (text.includes('pg_current_snapshot')) {
        return Promise.resolve({
          rows: [{ snap: snapshotStr, min_retained_txid: '0' }] as never[],
        });
      }
      return Promise.resolve({ rows: [] as never[] });
    },
  };
}

const decoder = new TextDecoder();

async function readUntil(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  pred: (text: string) => boolean,
): Promise<string> {
  let acc = '';
  while (!pred(acc)) {
    const { done, value } = await reader.read();
    if (done) break;
    acc += decoder.decode(value, { stream: true });
  }
  return acc;
}

describe('@sinvaljs/server Web Request/Response handler', () => {
  it('returns 405, 401, 400, and 403 for invalid or unauthorized requests', async () => {
    const hub = new SinvalHub({
      executor: fakeExecutor(),
      authorizeScopes: (_p, req) => req.filter((s) => s === 'ws:ok'),
    });
    const handler = createSinvalHandler({
      hub,
      headers: { 'access-control-allow-origin': 'https://app.example.com' },
      getPrincipal: (req) =>
        req.headers.get('x-user') === 'alice' ? { tenantId: 't1', principalId: 'alice' } : null,
    });

    try {
      const r405 = await handler(new Request('http://localhost/sinval/events', { method: 'POST' }));
      expect(r405.status).toBe(405);
      expect(r405.headers.get('allow')).toBe('GET');

      const r401 = await handler(new Request('http://localhost/sinval/events?scope=ws:ok'));
      expect(r401.status).toBe(401);
      expect(r401.headers.get('access-control-allow-origin')).toBe('https://app.example.com');

      const r400 = await handler(
        new Request('http://localhost/sinval/events', { headers: { 'x-user': 'alice' } }),
      );
      expect(r400.status).toBe(400);

      const r400Cursor = await handler(
        new Request('http://localhost/sinval/events?scope=ws:ok', {
          headers: { 'x-user': 'alice', 'last-event-id': 'not-a-cursor' },
        }),
      );
      expect(r400Cursor.status).toBe(400);

      const r403 = await handler(
        new Request('http://localhost/sinval/events?scope=ws:secret', {
          headers: { 'x-user': 'alice' },
        }),
      );
      expect(r403.status).toBe(403);
      expect(await r403.text()).not.toContain('ws:secret');
    } finally {
      hub.close();
    }
  });

  it('streams SSE hints over Web Response and closes cleanly on abort/cancel', async () => {
    const events: SinvalHubEvent[] = [];
    const hub = new SinvalHub({
      executor: fakeExecutor('10:10:'),
      authorizeScopes: (_p, req) => req,
      onEvent: (e) => events.push(e),
    });
    const handler = createSinvalHandler({
      hub,
      retryMs: 1500,
      getPrincipal: () => ({ tenantId: 't1', principalId: 'alice' }),
    });

    const controller = new AbortController();
    try {
      const res = await handler(
        new Request('http://localhost/sinval/events?scope=ws:1', { signal: controller.signal }),
      );
      expect(res.status).toBe(200);
      expect(res.headers.get('content-type')).toBe('text/event-stream; charset=utf-8');
      expect(res.headers.get('x-accel-buffering')).toBe('no');

      const reader = res.body!.getReader();
      const opening = await readUntil(reader, (s) => s.includes(': heartbeat\n\n'));
      expect(opening).toContain('retry: 1500\n\n');
      expect(opening).toContain('id: v1:10:10:');

      const row: SinvalOutboxRow = {
        txid: 10n,
        seq: 1n,
        tenantId: 't1',
        scopeKey: 'ws:1',
        eventType: 'item.changed',
        entityId: 'e-1',
      };
      hub.onTick({
        kind: 'page',
        prevSnapshot: snap(10),
        curSnapshot: snap(11),
        rows: [row],
        final: true,
      });

      const chunk = await readUntil(reader, (s) => s.includes('event: hint'));
      const frame = parseSseFrame(chunk);
      expect(frame).toEqual({
        kind: 'hint',
        id: 'v1:11:11:',
        hint: { scopeKey: 'ws:1', eventType: 'item.changed', entityId: 'e-1' },
      });

      controller.abort();
      const end = await reader.read();
      expect(end.done).toBe(true);
      expect(hub.connectionCount).toBe(0);
      expect(events.some((e) => e.type === 'closed' && e.reason === 'client')).toBe(true);
    } finally {
      hub.close();
    }
  });

  it('delivers everything queued, then the revoked frame, when the hub closes a lagging stream', async () => {
    const events: SinvalHubEvent[] = [];
    const hub = new SinvalHub({
      executor: fakeExecutor('10:10:'),
      authorizeScopes: (_p, req) => req,
      onEvent: (e) => events.push(e),
    });
    const handler = createSinvalHandler({
      hub,
      getPrincipal: () => ({ tenantId: 't1', principalId: 'alice' }),
    });

    try {
      const res = await handler(new Request('http://localhost/sinval/events?scope=ws:1'));
      const reader = res.body!.getReader();
      await readUntil(reader, (s) => s.includes(': heartbeat\n\n'));

      // The reader falls behind: three hints queue up unread, then a revocation closes the
      // connection. Closing must not discard the queue; the final frame is the one that matters.
      for (let i = 0; i < 3; i++) {
        hub.onTick({
          kind: 'page',
          prevSnapshot: snap(10 + i),
          curSnapshot: snap(11 + i),
          rows: [
            {
              txid: BigInt(10 + i),
              seq: 1n,
              tenantId: 't1',
              scopeKey: 'ws:1',
              eventType: 'item.changed',
              entityId: `e-${i}`,
            },
          ],
          final: true,
        });
      }
      hub.onTick({
        kind: 'control',
        prevSnapshot: snap(13),
        curSnapshot: snap(15),
        rows: [
          {
            txid: 14n,
            seq: 1n,
            tenantId: 't1',
            scopeKey: 'ws:1',
            eventType: SINVAL_REVOKE_EVENT,
            entityId: 'alice',
          },
        ],
      });
      expect(events.some((e) => e.type === 'closed' && e.reason === 'revoked')).toBe(true);

      let rest = '';
      for (;;) {
        const { done, value } = await reader.read();
        if (done) break;
        rest += decoder.decode(value, { stream: true });
      }
      const received = rest
        .split('\n\n')
        .filter((b) => b.trim().length > 0 && !b.startsWith(':'))
        .map((b): string => {
          const frame = parseSseFrame(`${b}\n\n`);
          if (frame === null) return 'unparsed';
          return frame.kind === 'hint' ? (frame.hint.entityId ?? '') : frame.kind;
        });
      expect(received).toEqual(['e-0', 'e-1', 'e-2', 'revoked']);
    } finally {
      hub.close();
    }
  });

  it('tracks bufferedBytes and evicts a stalled ReadableStream consumer', async () => {
    const events: SinvalHubEvent[] = [];
    const hub = new SinvalHub({
      executor: fakeExecutor('10:10:'),
      highWaterBytes: 256,
      authorizeScopes: (_p, req) => req,
      onEvent: (e) => events.push(e),
    });
    const handler = createSinvalHandler({
      hub,
      getPrincipal: () => ({ tenantId: 't1', principalId: 'slow' }),
    });

    try {
      const res = await handler(new Request('http://localhost/sinval/events?scope=ws:1'));
      expect(res.status).toBe(200);
      // Do NOT pull from res.body: simulate a stalled browser/network consumer.
      await new Promise((r) => setTimeout(r, 20));

      for (let i = 0; i < 10; i++) {
        hub.onTick({
          kind: 'page',
          prevSnapshot: snap(10 + i),
          curSnapshot: snap(11 + i),
          rows: [
            {
              txid: BigInt(10 + i),
              seq: BigInt(i + 1),
              tenantId: 't1',
              scopeKey: 'ws:1',
              eventType: 'item.changed',
              entityId: `entity-${i}-padding-to-exceed-high-water`,
            },
          ],
          final: true,
        });
      }

      expect(hub.connectionCount).toBe(0);
      expect(events.some((e) => e.type === 'closed' && e.reason === 'evicted_slow_consumer')).toBe(
        true,
      );
    } finally {
      hub.close();
    }
  });

  it('stamps X-Sinval-Epoch and updates Access-Control-Expose-Headers cleanly', () => {
    const h1 = new Headers();
    applySinvalEpochHeader(h1, null);
    expect(h1.get(SINVAL_EPOCH_HEADER)).toBeNull();

    const h2 = new Headers({ 'Access-Control-Expose-Headers': 'X-Request-Id' });
    applySinvalEpochHeader(h2, 'e1:10:10:');
    expect(h2.get(SINVAL_EPOCH_HEADER)).toBe('e1:10:10:');
    expect(h2.get('access-control-expose-headers')).toBe('X-Request-Id, x-sinval-epoch');

    // Does not duplicate if already present or wildcarded
    const h3 = new Headers({ 'Access-Control-Expose-Headers': '*' });
    applySinvalEpochHeader(h3, 'e1:10:10:');
    expect(h3.get('access-control-expose-headers')).toBe('*');
  });
});
