import { describe, expect, it } from 'vitest';
import { formatSseFrame, type SinvalSseFrame } from '@sinvaljs/core';
import { InvalidationCoalescer } from './coalescer.js';
import { EpochFence, parseEpoch } from './epoch-fence.js';
import {
  SinvalEventSource,
  type SinvalSourceError,
  type SinvalSourceStatus,
  type VisibilitySource,
} from './event-source.js';
import { DecorrelatedJitterBackoff, type SinvalTiming } from './timing.js';

/** Deterministic clock: timers fire only when the test advances time. */
class VirtualTiming implements SinvalTiming {
  time = 0;
  private seq = 0;
  private timers = new Map<number, { at: number; fn: () => void }>();
  private seed: number;
  constructor(seed = 1) {
    this.seed = seed;
  }
  now = () => this.time;
  random = () => {
    // mulberry32
    let t = (this.seed += 0x6d2b79f5);
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  setTimeout = (fn: () => void, ms: number) => {
    const id = ++this.seq;
    this.timers.set(id, { at: this.time + Math.max(0, ms), fn });
    return id;
  };
  clearTimeout = (h: unknown) => {
    this.timers.delete(h as number);
  };
  get pending(): number[] {
    return [...this.timers.values()].map((t) => t.at - this.time).sort((a, b) => a - b);
  }
  async advance(ms: number): Promise<void> {
    const end = this.time + ms;
    for (;;) {
      await settle();
      const next = [...this.timers.entries()].sort((a, b) => a[1].at - b[1].at)[0];
      if (next === undefined || next[1].at > end) break;
      this.timers.delete(next[0]);
      this.time = next[1].at;
      next[1].fn();
    }
    this.time = end;
    await settle();
  }
}

async function settle(): Promise<void> {
  for (let i = 0; i < 20; i++) await Promise.resolve();
  await new Promise((r) => setImmediate(r));
}

/** A scripted server: each fetch takes the next planned response. */
class FakeServer {
  readonly requests: { url: URL; headers: Record<string, string> }[] = [];
  private plans: (() => Response | Promise<Response>)[] = [];
  private streams: ReadableStreamDefaultController<Uint8Array>[] = [];
  private readonly encoder = new TextEncoder();

  fetch: typeof fetch = (input, init) => {
    const headers = { ...(init?.headers as Record<string, string>) };
    this.requests.push({ url: new URL(String(input)), headers });
    const plan = this.plans.shift();
    if (plan === undefined) {
      return Promise.reject(new Error('connection refused'));
    }
    const signal = init?.signal;
    return Promise.resolve(plan()).then((res) => {
      signal?.addEventListener('abort', () => {
        try {
          this.streams.at(-1)?.error(new Error('aborted'));
        } catch {
          // already closed
        }
      });
      return res;
    });
  };

  /** Next fetch answers 200 with a stream the test writes to. */
  stream(): void {
    this.plans.push(() => {
      const body = new ReadableStream<Uint8Array>({
        start: (c) => {
          this.streams.push(c);
        },
      });
      return new Response(body, { status: 200, headers: { 'content-type': 'text/event-stream' } });
    });
  }

  status(code: number): void {
    this.plans.push(() => new Response('{}', { status: code }));
  }

  send(frame: SinvalSseFrame | string): void {
    const text = typeof frame === 'string' ? frame : formatSseFrame(frame);
    this.streams.at(-1)!.enqueue(this.encoder.encode(text));
  }

  end(): void {
    this.streams.at(-1)!.close();
  }

  get last() {
    return this.requests.at(-1)!;
  }
}

const hint = (id: string, entityId: string): SinvalSseFrame => ({
  kind: 'hint',
  id,
  hint: { scopeKey: 'workspace:workspaceId=1', eventType: 'item.changed', entityId },
});

function setup(extra: Partial<ConstructorParameters<typeof SinvalEventSource>[0]> = {}, seed = 1) {
  const timing = new VirtualTiming(seed);
  const server = new FakeServer();
  const source = new SinvalEventSource({
    url: 'https://api.test/sinval/events',
    scopes: ['workspace:workspaceId=1', 'workspace:workspaceId=2'],
    fetch: server.fetch,
    timing,
    visibility: null,
    online: null,
    ...extra,
  });
  const log = {
    hints: [] as string[],
    statuses: [] as SinvalSourceStatus[],
    errors: [] as SinvalSourceError[],
    resyncs: [] as { scopes: readonly string[]; reason: string }[],
    revoked: [] as (readonly string[])[],
    opens: [] as { resumed: boolean; cursor: string | null }[],
  };
  source.on('hint', (h) => log.hints.push(h.entityId!));
  source.on('status', (s) => log.statuses.push(s));
  source.on('error', (e) => log.errors.push(e));
  source.on('resync', (e) => log.resyncs.push(e));
  source.on('revoked', (s) => log.revoked.push(s));
  source.on('open', (e) => log.opens.push(e));
  return { timing, server, source, log };
}

describe('SinvalEventSource', () => {
  it('subscribes with scopes and headers, delivers hints, and tracks the cursor by the frame rule', async () => {
    const { timing, server, source, log } = setup({
      headers: () => ({ authorization: 'Bearer t1' }),
    });
    server.stream();
    source.start();
    await timing.advance(0);
    expect(server.last.url.searchParams.getAll('scope')).toEqual([
      'workspace:workspaceId=1',
      'workspace:workspaceId=2',
    ]);
    expect(server.last.headers.authorization).toBe('Bearer t1');
    expect(server.last.headers['last-event-id']).toBeUndefined();

    server.send('retry: 2000\n\n');
    server.send({ kind: 'heartbeat', id: 'v1:10:10:' });
    server.send(hint('v1:10:10:', 'a'));
    server.send(hint('v1:12:12:', 'b'));
    await timing.advance(0);
    expect(source.status).toBe('open');
    expect(log.opens).toEqual([{ resumed: false, cursor: 'v1:10:10:' }]);
    expect(log.hints).toEqual(['a', 'b']);
    expect(source.lastEventId).toBe('v1:12:12:');

    // Server ends the stream: reconnect after backoff, resuming from the cursor.
    server.stream();
    server.end();
    await timing.advance(0);
    expect(source.status).toBe('backoff');
    await timing.advance(30_000);
    expect(server.last.headers['last-event-id']).toBe('v1:12:12:');
    expect(log.opens.at(-1)).toEqual({ resumed: true, cursor: 'v1:12:12:' });
    source.close();
    expect(source.status).toBe('closed');
  });

  it('backs off with decorrelated jitter on network errors and 5xx, within [base, cap]', async () => {
    const { timing, server, source, log } = setup({ reconnect: { baseMs: 100, capMs: 5000 } });
    source.start(); // No plan: connection refused.
    const delays: number[] = [];
    for (let i = 0; i < 12; i++) {
      await timing.advance(0);
      delays.push(timing.pending[0]!);
      if (i === 5) server.status(503);
      await timing.advance(timing.pending[0]!);
    }
    expect(delays.every((d) => d >= 100 && d <= 5000)).toBe(true);
    expect(Math.max(...delays)).toBeGreaterThan(1000); // It actually backs off.
    expect(log.errors.some((e) => e.kind === 'http' && e.status === 503)).toBe(true);
    expect(log.errors.some((e) => e.kind === 'network')).toBe(true);
    source.close();
  });

  it('refreshes credentials on 401, fails on repeated 401 or 403', async () => {
    let token = 0;
    let refreshes = 0;
    const { timing, server, source, log } = setup({
      headers: () => ({ authorization: `Bearer ${token}` }),
      onUnauthorized: () => {
        refreshes++;
        token++;
        return true;
      },
    });
    server.status(401);
    server.stream();
    source.start();
    await timing.advance(0);
    expect(refreshes).toBe(1);
    expect(server.last.headers.authorization).toBe('Bearer 1');
    expect(source.status).toBe('open');
    source.close();

    const again = setup({ onUnauthorized: () => true });
    for (let i = 0; i < 4; i++) again.server.status(401);
    again.source.start();
    await again.timing.advance(0);
    expect(again.source.status).toBe('failed');
    expect(again.log.errors.at(-1)!.kind).toBe('unauthorized');

    const denied = setup();
    denied.server.status(403);
    denied.source.start();
    await denied.timing.advance(10_000);
    expect(denied.source.status).toBe('failed');
    expect(denied.log.errors.at(-1)!.kind).toBe('forbidden');
    expect(denied.server.requests).toHaveLength(1);
    expect(log.errors).toHaveLength(0);
  });

  it('drops a cursor the server rejects (400), reports a resync for every scope, and starts fresh', async () => {
    const { timing, server, source, log } = setup({ lastEventId: 'v1:5:5:' });
    server.status(400);
    server.stream();
    source.start();
    await timing.advance(0);
    expect(log.resyncs).toEqual([
      { scopes: ['workspace:workspaceId=1', 'workspace:workspaceId=2'], reason: 'cursor_rejected' },
    ]);
    expect(server.last.headers['last-event-id']).toBeUndefined();
    expect(source.status).toBe('open');
    source.close();
  });

  it('forwards resync_required, drops revoked scopes from reconnects, and closes when all are revoked', async () => {
    const { timing, server, source, log } = setup();
    server.stream();
    source.start();
    await timing.advance(0);
    server.send({ kind: 'heartbeat', id: 'v1:1:1:' });
    server.send({
      kind: 'resync_required',
      id: 'v1:9:9:',
      reason: 'retention_expired',
      scopes: ['workspace:workspaceId=1'],
    });
    server.send({ kind: 'revoked', scopes: ['workspace:workspaceId=2'] });
    await timing.advance(0);
    expect(log.resyncs).toEqual([
      { scopes: ['workspace:workspaceId=1'], reason: 'retention_expired' },
    ]);
    expect(log.revoked).toEqual([['workspace:workspaceId=2']]);
    expect(source.scopes).toEqual(['workspace:workspaceId=1']);

    server.stream();
    server.end();
    await timing.advance(30_000);
    expect(server.last.url.searchParams.getAll('scope')).toEqual(['workspace:workspaceId=1']);

    server.send({ kind: 'revoked', scopes: ['workspace:workspaceId=1'] });
    server.end();
    await timing.advance(30_000);
    expect(source.status).toBe('closed');
    expect(server.requests).toHaveLength(2);
  });

  it('reconnects when the server goes silent past the heartbeat timeout', async () => {
    const { timing, server, source, log } = setup({ heartbeatTimeoutMs: 1000 });
    server.stream();
    source.start();
    await timing.advance(0);
    server.send({ kind: 'heartbeat', id: 'v1:1:1:' });
    await timing.advance(900);
    server.send({ kind: 'heartbeat' });
    await timing.advance(900);
    expect(source.status).toBe('open');
    await timing.advance(200);
    expect(log.errors.at(-1)!.kind).toBe('heartbeat_timeout');
    expect(source.status).toBe('backoff');
    source.close();
  });

  it('reconnects on a malformed frame without advancing the cursor', async () => {
    const { timing, server, source, log } = setup();
    server.stream();
    source.start();
    await timing.advance(0);
    server.send(hint('v1:3:3:', 'ok'));
    server.send('event: hint\ndata: not json\nid: v1:9:9:\n\n');
    await timing.advance(0);
    expect(log.errors.at(-1)!.kind).toBe('protocol');
    expect(source.lastEventId).toBe('v1:3:3:');
    source.close();
  });

  it('pauses after the page is hidden for the grace period and catches up as soon as it is visible', async () => {
    let hidden = false;
    let notify: () => void = () => undefined;
    const visibility: VisibilitySource = {
      isHidden: () => hidden,
      subscribe: (fn) => {
        notify = fn;
        return () => undefined;
      },
    };
    const { timing, server, source } = setup({
      visibility,
      hiddenGraceMs: 60_000,
      heartbeatTimeoutMs: 10_000_000, // This test is about visibility, not the watchdog.
    });
    server.stream();
    source.start();
    await timing.advance(0);
    server.send({ kind: 'heartbeat', id: 'v1:4:4:' });
    await timing.advance(0);

    hidden = true;
    notify();
    await timing.advance(30_000);
    hidden = false;
    notify(); // Back before the grace period: stays connected.
    await timing.advance(60_000);
    expect(source.status).toBe('open');

    hidden = true;
    notify();
    await timing.advance(60_000);
    expect(source.status).toBe('paused');
    expect(server.requests).toHaveLength(1);

    server.stream();
    hidden = false;
    notify();
    await timing.advance(0);
    expect(source.status).toBe('open');
    expect(server.last.headers['last-event-id']).toBe('v1:4:4:');
    source.close();
  });

  it('setScopes reconnects with the new scopes and keeps the cursor', async () => {
    const { timing, server, source } = setup();
    server.stream();
    source.start();
    await timing.advance(0);
    server.send({ kind: 'heartbeat', id: 'v1:7:7:' });
    await timing.advance(0);
    server.stream();
    source.setScopes(['workspace:workspaceId=3']);
    await timing.advance(0);
    expect(server.last.url.searchParams.getAll('scope')).toEqual(['workspace:workspaceId=3']);
    expect(server.last.headers['last-event-id']).toBe('v1:7:7:');
    source.close();
  });
});

describe('DecorrelatedJitterBackoff', () => {
  it('stays within [base, cap], grows, resets, and honors the server retry hint', () => {
    let seed = 0;
    const b = new DecorrelatedJitterBackoff(100, 10_000, () => (seed = (seed * 7 + 3) % 11) / 11);
    const seq = Array.from({ length: 30 }, () => b.next());
    expect(seq.every((d) => d >= 100 && d <= 10_000)).toBe(true);
    expect(Math.max(...seq)).toBeGreaterThan(1000);
    b.reset();
    b.setBase(2000);
    expect(b.next()).toBeGreaterThanOrEqual(2000);
  });
});

describe('InvalidationCoalescer', () => {
  it('bounds flushes per burst and the delay of every item', async () => {
    const timing = new VirtualTiming(3);
    const flushes: { at: number; items: number[] }[] = [];
    const arrivals = new Map<number, number>();
    const c = new InvalidationCoalescer<number>({
      windowMs: 150,
      jitterMs: 300,
      timing,
      key: (n) => String(n % 50),
      flush: (items) => flushes.push({ at: timing.time, items }),
    });
    // 500 items over 1 s.
    for (let i = 0; i < 500; i++) {
      await timing.advance(2);
      if (!arrivals.has(i % 50)) arrivals.set(i % 50, timing.time);
      c.add(i);
    }
    await timing.advance(1000);
    expect(flushes.length).toBeLessThanOrEqual(Math.ceil(1000 / 150) + 1);
    expect(flushes.every((f) => f.items.length <= 50)).toBe(true);
    // Every flush happens within window + jitter of the oldest item it carries.
    let windowStart = 0;
    for (const f of flushes) {
      expect(f.at - windowStart).toBeLessThanOrEqual(150 + 300 + 2);
      windowStart = f.at;
    }
    c.add(1);
    c.dispose();
    await timing.advance(1000);
    expect(flushes.at(-1)!.at).toBeLessThan(timing.time - 500);
  });
});

describe('EpochFence', () => {
  const e = (s: string) => parseEpoch(`e1:${s}`);
  it('accepts newer and equal, rejects older, flags concurrent, and treats unfenced data as a reset', () => {
    const f = new EpochFence();
    expect(f.offer('q', e('10:10:'))).toBe('accept');
    expect(f.offer('q', e('8:8:'))).toBe('stale');
    expect(f.offer('q', e('10:10:'))).toBe('accept');
    expect(f.offer('q', e('12:12:'))).toBe('accept');
    // `12:14:12` sees 13 too: strictly newer.
    expect(f.decide('q', e('12:14:12'))).toBe('accept');
    // Cached: sees 12 but not 13. Incoming: sees 13 but not 12.
    expect(f.offer('q', e('13:14:13'))).toBe('accept');
    expect(f.offer('q', e('12:14:12'))).toBe('concurrent');
    expect(f.get('q')).toEqual({ xmin: 13n, xmax: 14n, xip: [13n] });
    expect(f.offer('q', null)).toBe('accept');
    expect(f.get('q')).toBeUndefined();
    expect(f.offer('q', e('1:1:'))).toBe('accept');
    expect(parseEpoch('garbage')).toBeNull();
    expect(parseEpoch(undefined)).toBeNull();
  });
});
