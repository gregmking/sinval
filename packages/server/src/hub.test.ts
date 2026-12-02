import { describe, expect, it } from 'vitest';
import {
  SINVAL_ALL_SCOPES,
  SINVAL_REVOKE_EVENT,
  SinvalCursorError,
  parsePgSnapshot,
  parseSseFrame,
  type SinvalOutboxRow,
  type SinvalSseFrame,
} from '@sinval/core';
import { type QueryExecutor, type SinvalTick } from '@sinval/pg';
import { SinvalAuthorizationError, SinvalRequestError } from './errors.js';
import { SinvalHub, type SinvalHubEvent, type SinvalSink } from './hub.js';

const WS1 = 'workspace:workspaceId=ws-1';
const WS2 = 'workspace:workspaceId=ws-2';

/** Executor that only knows `pg_current_snapshot()`; fresh connections never replay. */
function fakeExecutor(snapshot = '100:100:', gate: Promise<void> | null = null): QueryExecutor {
  return {
    query: async (sql: string) => {
      if (!sql.includes('pg_current_snapshot')) {
        throw new Error(`unexpected query in unit test: ${sql}`);
      }
      await gate;
      return { rows: [{ snap: snapshot }] };
    },
  } as unknown as QueryExecutor;
}

class RecordingSink implements SinvalSink {
  readonly chunks: string[] = [];
  closed = false;
  bufferedBytes = 0;
  constructor(private readonly accumulate = false) {}
  write(chunk: string): void {
    this.chunks.push(chunk);
    if (this.accumulate) this.bufferedBytes += chunk.length;
  }
  close(): void {
    this.closed = true;
  }
  get frames(): SinvalSseFrame[] {
    return this.chunks
      .join('')
      .split('\n\n')
      .flatMap((b) => {
        const f = b.trim().length > 0 ? parseSseFrame(b) : null;
        return f === null ? [] : [f];
      });
  }
  get hintIds(): string[] {
    return this.frames.flatMap((f) => (f.kind === 'hint' ? [f.hint.entityId ?? ''] : []));
  }
}

function hub(
  options: Partial<ConstructorParameters<typeof SinvalHub>[0]> = {},
  allow: (tenant: string, principal: string) => readonly string[] = () => [WS1, WS2],
) {
  const events: SinvalHubEvent[] = [];
  const h = new SinvalHub({
    executor: fakeExecutor(),
    schema: 'public',
    authorizeScopes: (p, requested) => {
      const ok = new Set(allow(p.tenantId, p.principalId));
      return Promise.resolve(requested.filter((k) => ok.has(k)));
    },
    onEvent: (e) => events.push(e),
    ...options,
  });
  return { h, events };
}

const row = (
  txid: number,
  tenantId: string,
  scopeKey: string,
  entityId: string,
  eventType = 'item.changed',
): SinvalOutboxRow => ({ txid: BigInt(txid), seq: 1n, tenantId, scopeKey, eventType, entityId });

const page = (prev: string, cur: string, rows: SinvalOutboxRow[], final = true): SinvalTick => ({
  kind: 'page',
  prevSnapshot: parsePgSnapshot(prev),
  curSnapshot: parsePgSnapshot(cur),
  rows,
  final,
});

const control = (rows: SinvalOutboxRow[]): SinvalTick => ({
  kind: 'control',
  prevSnapshot: parsePgSnapshot('100:100:'),
  curSnapshot: parsePgSnapshot('110:110:'),
  rows,
});

const revocation = (tenantId: string, principalId: string, scopeKey: string) =>
  row(105, tenantId, scopeKey, principalId, SINVAL_REVOKE_EVENT);

async function live(
  h: SinvalHub,
  tenantId: string,
  principalId: string,
  scopes: string[],
  sink = new RecordingSink(),
) {
  const conn = await h.connect({ principal: { tenantId, principalId }, scopeKeys: scopes, sink });
  conn.start();
  // Fresh connections take a snapshot, send a heartbeat with the cursor, then go live.
  for (let i = 0; i < 50 && !sink.frames.some((f) => f.kind === 'heartbeat'); i++) {
    await new Promise((r) => setTimeout(r, 1));
  }
  return { conn, sink };
}

describe('SinvalHub request validation and authorization', () => {
  it('rejects malformed requests before touching authorization', async () => {
    const { h } = hub();
    const connect = (scopeKeys: string[], lastEventId: string | null = null, tenantId = 't') =>
      h.connect({
        principal: { tenantId, principalId: 'p' },
        scopeKeys,
        lastEventId,
        sink: new RecordingSink(),
      });
    await expect(connect([])).rejects.toBeInstanceOf(SinvalRequestError);
    await expect(connect([SINVAL_ALL_SCOPES])).rejects.toBeInstanceOf(SinvalRequestError);
    await expect(connect([''])).rejects.toBeInstanceOf(SinvalRequestError);
    await expect(connect(['x'.repeat(513)])).rejects.toBeInstanceOf(SinvalRequestError);
    await expect(connect([WS1], null, '')).rejects.toBeInstanceOf(SinvalRequestError);
    await expect(connect(Array.from({ length: 65 }, (_, i) => `s:${i}`))).rejects.toBeInstanceOf(
      SinvalRequestError,
    );
    await expect(connect([WS1], 'garbage')).rejects.toBeInstanceOf(SinvalCursorError);
    expect(h.connectionCount).toBe(0);
    h.close();
  });

  it('denies the whole connection if any scope is unauthorized, and unregisters it', async () => {
    const { h } = hub({}, () => [WS1]);
    const err = await h
      .connect({
        principal: { tenantId: 't', principalId: 'p' },
        scopeKeys: [WS1, WS2],
        sink: new RecordingSink(),
      })
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(SinvalAuthorizationError);
    expect((err as SinvalAuthorizationError).deniedScopes).toEqual([WS2]);
    expect(h.connectionCount).toBe(0);
    h.close();
  });
});

describe('SinvalHub live delivery', () => {
  it('routes hints by tenant and scope, never across tenants', async () => {
    const { h } = hub();
    const a = await live(h, 'tenant-a', 'alice', [WS1]);
    const b = await live(h, 'tenant-b', 'bob', [WS1]);
    h.onTick(
      page('100:100:', '110:110:', [
        row(101, 'tenant-a', WS1, 'a1'),
        row(102, 'tenant-b', WS1, 'b1'),
        row(103, 'tenant-a', WS2, 'a-other-scope'),
        row(104, 'tenant-a', WS1, 'sinval-ctl', SINVAL_REVOKE_EVENT),
      ]),
    );
    expect(a.sink.hintIds).toEqual(['a1']);
    expect(b.sink.hintIds).toEqual(['b1']);
    h.close();
  });

  it('applies the cursor rule: only the last frame of the final page carries the new cursor', async () => {
    const { h } = hub();
    const a = await live(h, 't', 'p', [WS1]);
    const before = a.sink.frames.length;
    h.onTick(
      page('100:100:', '110:110:', [row(101, 't', WS1, 'x1'), row(102, 't', WS1, 'x2')], false),
    );
    h.onTick(page('100:100:', '110:110:', [row(103, 't', WS1, 'x3')], true));
    const hints = a.sink.frames.slice(before);
    expect(hints.map((f) => f.kind)).toEqual(['hint', 'hint', 'hint']);
    // Frames before the final one carry the previous cursor (safe to resume from).
    expect(hints[0]!.id).toBe(hints[1]!.id);
    expect(hints[2]!.id).not.toBe(hints[0]!.id);
    expect(hints[2]!.id).toMatch(/^v1:110:110:/);
    h.close();
  });

  it('advances a subscriber with no hints silently; the heartbeat carries the cursor', async () => {
    const { h } = hub({ heartbeatMs: 20 });
    const a = await live(h, 't', 'p', [WS1]);
    h.onTick(page('100:100:', '120:120:', [row(101, 't', WS2, 'not-mine')]));
    expect(a.sink.hintIds).toEqual([]);
    for (let i = 0; i < 100; i++) {
      if (a.sink.frames.some((f) => f.kind === 'heartbeat' && f.id?.startsWith('v1:120:'))) break;
      await new Promise((r) => setTimeout(r, 5));
    }
    expect(a.sink.frames.some((f) => f.kind === 'heartbeat' && f.id?.startsWith('v1:120:'))).toBe(
      true,
    );
    h.close();
  });

  it('a tick that starts past the cursor resyncs instead of skipping the gap', async () => {
    const { h, events } = hub();
    const a = await live(h, 't', 'p', [WS1]);
    h.onTick(page('100:100:', '110:110:', [row(101, 't', WS1, 'x1')]));
    // Contiguous and overlapping ticks are fine; this one leaves (110, 150] undelivered.
    h.onTick(page('105:105:', '115:115:', [row(112, 't', WS1, 'x2')]));
    expect(a.sink.frames.some((f) => f.kind === 'resync_required')).toBe(false);
    h.onTick(page('150:150:', '160:160:', [row(155, 't', WS1, 'x3')]));
    const resyncs = a.sink.frames.filter((f) => f.kind === 'resync_required');
    expect(resyncs).toHaveLength(1);
    expect(resyncs[0]).toMatchObject({ reason: 'broker_gap', scopes: [WS1] });
    expect(resyncs[0]!.id).toMatch(/^v1:150:150:/);
    // The tick itself is still delivered after the resync, and moves the cursor on.
    expect(a.sink.hintIds).toEqual(['x1', 'x2', 'x3']);
    expect(a.sink.frames.at(-1)!.id).toMatch(/^v1:160:160:/);
    expect(events.filter((e) => e.type === 'resync_sent')).toHaveLength(1);
    h.close();
  });

  it('forwards a relay resync_required once, with the subscription scopes', async () => {
    const { h } = hub();
    const a = await live(h, 't', 'p', [WS1, WS2]);
    const tick: SinvalTick = {
      kind: 'resync_required',
      prevSnapshot: parsePgSnapshot('100:100:'),
      curSnapshot: parsePgSnapshot('200:200:'),
    } as SinvalTick;
    h.onTick(tick);
    h.onTick(tick);
    const resyncs = a.sink.frames.filter((f) => f.kind === 'resync_required');
    expect(resyncs).toHaveLength(1);
    expect(resyncs[0]).toMatchObject({ reason: 'retention_expired', scopes: [WS1, WS2] });
    h.close();
  });
});

describe('SinvalHub revocation', () => {
  it('revokes one scope, keeps the rest, and ignores same-named principals in other tenants', async () => {
    const { h, events } = hub();
    const a = await live(h, 'tenant-a', 'p', [WS1, WS2]);
    const b = await live(h, 'tenant-b', 'p', [WS1]);
    h.onTick(control([revocation('tenant-a', 'p', WS1)]));
    h.onTick(control([revocation('tenant-a', 'p', WS1)])); // Idempotent.
    h.onTick(
      page('100:100:', '110:110:', [
        row(106, 'tenant-a', WS1, 'gone'),
        row(107, 'tenant-a', WS2, 'kept'),
        row(108, 'tenant-b', WS1, 'b'),
      ]),
    );
    expect(a.sink.frames.filter((f) => f.kind === 'revoked')).toEqual([
      { kind: 'revoked', scopes: [WS1] },
    ]);
    expect(a.sink.hintIds).toEqual(['kept']);
    expect(a.conn.scopes).toEqual([WS2]);
    expect(b.sink.hintIds).toEqual(['b']);
    expect(events.filter((e) => e.type === 'revoked')).toHaveLength(1);
    h.close();
  });

  it('closes the connection when every scope is revoked', async () => {
    const { h } = hub();
    const a = await live(h, 't', 'p', [WS1, WS2]);
    h.onTick(control([revocation('t', 'p', SINVAL_ALL_SCOPES)]));
    expect(await a.conn.closed).toBe('revoked');
    expect(a.sink.closed).toBe(true);
    expect(h.connectionCount).toBe(0);
    h.close();
  });

  it('a revocation arriving while authorization is in flight closes the connection on start', async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const h = new SinvalHub({
      executor: fakeExecutor(),
      schema: 'public',
      authorizeScopes: async (_p, requested) => {
        await gate;
        return requested;
      },
    });
    const sink = new RecordingSink();
    const pending = h.connect({
      principal: { tenantId: 't', principalId: 'p' },
      scopeKeys: [WS1],
      sink,
    });
    h.onTick(control([revocation('t', 'p', WS1)]));
    release();
    const conn = await pending;
    expect(sink.chunks).toHaveLength(0); // Nothing is written before start().
    conn.start();
    expect(await conn.closed).toBe('revoked');
    expect(sink.frames).toEqual([{ kind: 'revoked', scopes: [WS1] }]);
    h.close();
  });
});

describe('SinvalHub backpressure and lifecycle', () => {
  it('evicts a slow consumer past the high-water mark', async () => {
    const { h } = hub({ highWaterBytes: 300 });
    const a = await live(h, 't', 'p', [WS1], new RecordingSink(true));
    const rows = Array.from({ length: 20 }, (_, i) => row(101 + i, 't', WS1, `e${i}`));
    h.onTick(page('100:100:', '130:130:', rows));
    expect(await a.conn.closed).toBe('evicted_slow_consumer');
    expect(h.connectionCount).toBe(0);
    h.close();
  });

  it('evicts a connection whose start-up backlog exceeds maxBufferedTicks', async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const { h } = hub({ executor: fakeExecutor('100:100:', gate), maxBufferedTicks: 3 });
    const conn = await h.connect({
      principal: { tenantId: 't', principalId: 'p' },
      scopeKeys: [WS1],
      sink: new RecordingSink(),
    });
    conn.start(); // Blocks on the snapshot query.
    for (let i = 0; i < 4; i++) h.onTick(page('100:100:', `${110 + i}:${110 + i}:`, []));
    expect(await conn.closed).toBe('evicted_replay_backlog');
    release();
    h.close();
  });

  it('drains ticks buffered during start-up, skipping what the snapshot already covers', async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => {
      release = r;
    });
    const { h } = hub({ executor: fakeExecutor('110:110:', gate) });
    const sink = new RecordingSink();
    const conn = await h.connect({
      principal: { tenantId: 't', principalId: 'p' },
      scopeKeys: [WS1],
      sink,
    });
    conn.start();
    h.onTick(page('100:100:', '110:110:', [row(105, 't', WS1, 'covered-by-snapshot')]));
    h.onTick(page('110:110:', '120:120:', [row(111, 't', WS1, 'new')]));
    release();
    for (let i = 0; i < 50 && sink.hintIds.length === 0; i++) {
      await new Promise((r) => setTimeout(r, 1));
    }
    expect(sink.hintIds).toEqual(['new']);
    h.close();
  });

  it('close() ends every connection and refuses new ones', async () => {
    const { h } = hub();
    const a = await live(h, 't', 'p', [WS1]);
    h.close();
    expect(await a.conn.closed).toBe('hub_closed');
    await expect(
      h.connect({
        principal: { tenantId: 't', principalId: 'p' },
        scopeKeys: [WS1],
        sink: new RecordingSink(),
      }),
    ).rejects.toThrow(/closed/);
  });

  it('a client close is reported once and stops delivery', async () => {
    const { h, events } = hub();
    const a = await live(h, 't', 'p', [WS1]);
    a.conn.close();
    a.conn.close();
    h.onTick(page('100:100:', '110:110:', [row(101, 't', WS1, 'late')]));
    expect(await a.conn.closed).toBe('client');
    expect(a.sink.hintIds).toEqual([]);
    expect(events.filter((e) => e.type === 'closed')).toHaveLength(1);
    h.close();
  });
});
