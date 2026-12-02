import { describe, expect, it } from 'vitest';
import { type SinvalSourceListeners, type SinvalTiming } from '@sinval/client';
import { type SinvalWireHint } from '@sinval/core';
import { QueryClient, QueryObserver, type QueryKey } from '@tanstack/react-query';
import { SinvalQueryBridge, sinvalMeta, type SinvalQueryBridgeOptions } from './bridge.js';
import { SinvalCutover, type CutoverState } from './cutover.js';

const S1 = 'workspace:workspaceId=1';
const S2 = 'workspace:workspaceId=2';
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

class FakeSource {
  private readonly l = new Map<string, Set<(...a: unknown[]) => void>>();
  on<K extends keyof SinvalSourceListeners>(event: K, listener: SinvalSourceListeners[K]) {
    const set = this.l.get(event) ?? new Set();
    this.l.set(event, set);
    set.add(listener as (...a: unknown[]) => void);
    return () => set.delete(listener as (...a: unknown[]) => void);
  }
  emit<K extends keyof SinvalSourceListeners>(
    event: K,
    ...args: Parameters<SinvalSourceListeners[K]>
  ) {
    for (const fn of this.l.get(event) ?? []) fn(...args);
  }
  hint(scopeKey: string, entityId: string | null, eventType = 'item.changed') {
    this.emit('hint', { scopeKey, eventType, entityId } satisfies SinvalWireHint);
  }
}

/** Virtual timers for the coalescer and cutover; TanStack itself runs on real time. */
class ManualTiming implements SinvalTiming {
  time = 0;
  private timers: { at: number; fn: () => void; id: number }[] = [];
  private seq = 0;
  now = () => this.time;
  random = () => 0.5;
  setTimeout = (fn: () => void, ms: number) => {
    this.timers.push({ at: this.time + ms, fn, id: ++this.seq });
    return this.seq;
  };
  clearTimeout = (h: unknown) => {
    this.timers = this.timers.filter((t) => t.id !== h);
  };
  async advance(ms: number) {
    const end = this.time + ms;
    for (;;) {
      await sleep(5);
      this.timers.sort((a, b) => a.at - b.at);
      const next = this.timers[0];
      if (next === undefined || next.at > end) break;
      this.timers.shift();
      this.time = next.at;
      next.fn();
    }
    this.time = end;
    await sleep(5);
  }
}

function setup(options: Partial<SinvalQueryBridgeOptions> = {}) {
  const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  const source = new FakeSource();
  const timing = new ManualTiming();
  const bridge = new SinvalQueryBridge(queryClient, { source, timing, ...options });
  const calls = new Map<string, number>();
  const observe = (
    key: QueryKey,
    meta: ReturnType<typeof sinvalMeta>,
    value = () => key.join('/'),
  ) => {
    const observer = new QueryObserver(queryClient, {
      queryKey: key,
      meta,
      queryFn: () => {
        calls.set(key.join('/'), (calls.get(key.join('/')) ?? 0) + 1);
        return Promise.resolve(value());
      },
    });
    const unsubscribe = observer.subscribe(() => undefined);
    return { observer, unsubscribe };
  };
  return { queryClient, source, timing, bridge, calls, observe };
}

describe('SinvalQueryBridge invalidation', () => {
  it('routes hints by scope, entity, and event type, and coalesces a burst into one refetch', async () => {
    const { source, timing, calls, observe, bridge } = setup();
    observe(['item', 'a'], sinvalMeta({ scopes: [S1], entityId: 'a' }));
    observe(['items', '1'], sinvalMeta({ scopes: [S1] }));
    observe(['items', '2'], sinvalMeta({ scopes: [S2] }));
    observe(['comments', '1'], sinvalMeta({ scopes: [S1], events: ['comment.added'] }));
    observe(['unrelated'], { sinval: undefined as never });
    await sleep(20);
    calls.clear();

    for (let i = 0; i < 25; i++) source.hint(S1, 'a');
    source.hint(S1, 'b');
    await timing.advance(149);
    expect(calls.size).toBe(0); // Still inside the window.
    await timing.advance(301);
    expect(Object.fromEntries(calls)).toEqual({ 'item/a': 1, 'items/1': 1 });

    calls.clear();
    source.hint(S1, null, 'comment.added');
    await timing.advance(500);
    expect(Object.fromEntries(calls)).toEqual({ 'item/a': 1, 'items/1': 1, 'comments/1': 1 });
    bridge.dispose();
  });

  it('resync invalidates whole scopes; revoked scopes are reset so their data does not linger', async () => {
    const { source, timing, calls, observe, queryClient, bridge } = setup();
    observe(['items', '1'], sinvalMeta({ scopes: [S1] }));
    observe(['items', '2'], sinvalMeta({ scopes: [S2] }));
    await sleep(20);
    calls.clear();
    source.emit('resync', { scopes: [S2], reason: 'retention_expired' });
    await timing.advance(500);
    expect(Object.fromEntries(calls)).toEqual({ 'items/2': 1 });

    let removed: readonly string[] = [];
    const custom = setup({ onRevoked: (s) => (removed = s) });
    custom.source.emit('revoked', [S1]);
    expect(removed).toEqual([S1]);

    source.emit('revoked', [S1]);
    // reset: data dropped at once (the active query refetches, which a real server would deny).
    expect(queryClient.getQueryState(['items', '1'])?.dataUpdatedAt).toBe(0);
    bridge.dispose();
  });

  it('on a fresh connection, refetches only queries not known to be newer than its start', async () => {
    const { source, queryClient, bridge, timing } = setup();
    const keys = { fresh: ['fresh'], old: ['old'], unknown: ['unknown'] } as const;
    const fetched: string[] = [];
    const epochs: Record<string, string | null> = {
      fresh: 'e1:20:20:',
      old: 'e1:5:5:',
      unknown: null,
    };
    for (const [name, key] of Object.entries(keys)) {
      new QueryObserver(queryClient, {
        queryKey: key,
        meta: sinvalMeta({ scopes: [S1] }),
        queryFn: bridge.queryFn(() => {
          fetched.push(name);
          return Promise.resolve({ data: name, epoch: epochs[name] });
        }),
      }).subscribe(() => undefined);
    }
    await sleep(20);
    fetched.length = 0;
    source.emit('open', { resumed: true, cursor: 'v1:10:10:' });
    await timing.advance(0);
    expect(fetched).toEqual([]);
    source.emit('open', { resumed: false, cursor: 'v1:10:10:' });
    await sleep(20);
    expect(fetched.sort()).toEqual(['old', 'unknown']);
    bridge.dispose();
  });
});

describe('SinvalQueryBridge epoch fencing', () => {
  it('a slow older response never overwrites a newer mutation result; concurrent ones refetch', async () => {
    const { queryClient, bridge, timing } = setup();
    const key = ['doc', '1'];
    let next: { data: string; epoch: string | null; delay: number } = {
      data: 'v10',
      epoch: 'e1:10:10:',
      delay: 0,
    };
    const observer = new QueryObserver(queryClient, {
      queryKey: key,
      queryFn: bridge.queryFn(async () => {
        const r = next;
        await sleep(r.delay);
        return { data: r.data, epoch: r.epoch };
      }),
    });
    observer.subscribe(() => undefined);
    await sleep(20);
    expect(queryClient.getQueryData(key)).toBe('v10');

    // A refetch starts and reads at epoch 11, slowly...
    next = { data: 'v11', epoch: 'e1:11:11:', delay: 60 };
    const slow = queryClient.refetchQueries({ queryKey: key });
    // ...meanwhile a mutation commits and its response (epoch 12) lands first.
    expect(bridge.setQueryData(key, 'v12', 'e1:12:12:')).toBe(true);
    await slow;
    expect(queryClient.getQueryData(key)).toBe('v12');
    // An even older mutation response is ignored too.
    expect(bridge.setQueryData(key, 'v9', 'e1:9:9:')).toBe(false);
    expect(queryClient.getQueryData(key)).toBe('v12');

    // Concurrent: sees 13 but not 12 (cached sees 12 not 13): keep, then refetch to converge.
    expect(bridge.setQueryData(key, 'v13', 'e1:13:14:13')).toBe(true);
    next = { data: 'v-both', epoch: 'e1:15:15:', delay: 0 };
    expect(bridge.setQueryData(key, 'v12b', 'e1:12:14:12')).toBe(false);
    expect(queryClient.getQueryData(key)).toBe('v13');
    await timing.advance(0);
    await sleep(20);
    expect(queryClient.getQueryData(key)).toBe('v-both');

    // Unfenced data is accepted and clears the epoch.
    expect(bridge.setQueryData(key, 'plain', null)).toBe(true);
    expect(
      bridge.fence.get(queryClient.getQueryCache().find({ queryKey: key })!.queryHash),
    ).toBeUndefined();
    queryClient.removeQueries({ queryKey: key });
    bridge.dispose();
  });
});

describe('SinvalCutover', () => {
  function cutoverSetup(opts: { fail?: number } = {}) {
    const env = setup();
    const key = ['run', 'r1'];
    let committed = false;
    let failures = opts.fail ?? 0;
    let delay = 0;
    const observer = new QueryObserver(env.queryClient, {
      queryKey: key,
      queryFn: async () => {
        const snapshot = committed ? 'committed' : 'draft';
        await sleep(delay);
        if (committed && failures > 0) {
          failures--;
          throw new Error('fetch failed');
        }
        return snapshot;
      },
    });
    observer.subscribe(() => undefined);
    const states: CutoverState[] = [];
    const make = (streamDone: boolean) => {
      const c = new SinvalCutover(
        env.queryClient,
        env.bridge,
        {
          queryKey: key,
          entityId: 'r1',
          events: ['run.committed'],
          streamDone,
          commitTimeoutMs: 1000,
          retryDelayMs: 10,
        },
        env.timing,
      );
      c.subscribe(() => {
        const s = c.getSnapshot();
        states.push(s);
        // The invariant: the stream is hidden only when the committed result is cached.
        // Recorded, not thrown: a throw inside a listener would be swallowed by the retry loop.
        if (!s.showStream && env.queryClient.getQueryData(key) !== 'committed') {
          violations.push(
            `stream hidden while cache holds ${String(env.queryClient.getQueryData(key))}`,
          );
        }
      });
      return c;
    };
    const violations: string[] = [];
    const commitSilently = () => {
      committed = true;
    };
    const commit = () => {
      commitSilently();
      env.source.hint(S1, 'r1', 'run.committed');
    };
    return {
      ...env,
      key,
      make,
      commit,
      commitSilently,
      states,
      violations,
      setDelay: (d: number) => (delay = d),
    };
  }

  it('commit hint after the stream ends: refreshes, then hands off', async () => {
    const t = cutoverSetup();
    await sleep(20);
    const c = t.make(false);
    expect(c.getSnapshot().phase).toBe('streaming');
    c.setStreamDone(true);
    expect(c.getSnapshot()).toMatchObject({
      phase: 'awaiting_commit',
      showStream: true,
      isHandingOff: true,
    });
    t.commit();
    await sleep(30);
    expect(c.getSnapshot()).toMatchObject({ phase: 'handed_off', showStream: false });
    expect(t.states.map((s) => s.phase)).toEqual(['awaiting_commit', 'refreshing', 'handed_off']);
    expect(t.violations).toEqual([]);
    c.dispose();
  });

  it('commit hint before the stream ends: prefetches, hands off the moment the stream ends', async () => {
    const t = cutoverSetup();
    await sleep(20);
    const c = t.make(false);
    t.commit();
    await sleep(30);
    expect(c.getSnapshot().showStream).toBe(true); // Stream still running: keep showing it.
    c.setStreamDone(true);
    expect(c.getSnapshot().phase).toBe('handed_off');
    expect(t.violations).toEqual([]);
    c.dispose();
  });

  it('a fetch that started before the commit does not count as the handoff', async () => {
    const t = cutoverSetup();
    await sleep(20);
    const c = t.make(true);
    t.setDelay(50);
    const preCommit = t.queryClient.refetchQueries({ queryKey: t.key }); // Reads 'draft'.
    await sleep(5);
    t.commit();
    await preCommit;
    await sleep(120);
    expect(c.getSnapshot().phase).toBe('handed_off');
    expect(t.queryClient.getQueryData(t.key)).toBe('committed');
    expect(t.violations).toEqual([]);
    c.dispose();
  });

  it('no commit hint: falls back to a refetch after commitTimeoutMs', async () => {
    const t = cutoverSetup();
    await sleep(20);
    const c = t.make(true);
    // The commit happens but its hint never reaches this client (e.g. absorbed by a resync).
    t.commitSilently();
    await t.timing.advance(999);
    expect(c.getSnapshot().phase).toBe('awaiting_commit');
    await t.timing.advance(1);
    await sleep(30);
    expect(c.getSnapshot().phase).toBe('handed_off');
    expect(t.violations).toEqual([]);
    expect(t.violations).toEqual([]);
    c.dispose();
  });

  it('retries a failed refetch while the stream stays visible, and reports an error after the last attempt', async () => {
    const ok = cutoverSetup({ fail: 2 });
    await sleep(20);
    const c = ok.make(true);
    ok.commit();
    for (let i = 0; i < 6; i++) await ok.timing.advance(10);
    await sleep(30);
    expect(c.getSnapshot().phase).toBe('handed_off');
    c.dispose();

    const bad = cutoverSetup({ fail: 3 });
    await sleep(20);
    const d = bad.make(true);
    bad.commit();
    for (let i = 0; i < 6; i++) await bad.timing.advance(10);
    await sleep(30);
    expect(d.getSnapshot()).toMatchObject({ phase: 'error', showStream: true });
    expect(d.getSnapshot().error).toBeInstanceOf(Error);
    d.dispose();
  });

  it('ignores hints for other runs, events, or scopes', async () => {
    const t = cutoverSetup();
    await sleep(20);
    const c = new SinvalCutover(
      t.queryClient,
      t.bridge,
      {
        queryKey: t.key,
        entityId: 'r1',
        events: ['run.committed'],
        scopeKey: S1,
        streamDone: true,
      },
      t.timing,
    );
    t.source.hint(S1, 'r2', 'run.committed');
    t.source.hint(S1, 'r1', 'run.progress');
    t.source.hint(S2, 'r1', 'run.committed');
    await sleep(20);
    expect(c.getSnapshot().phase).toBe('awaiting_commit');
    expect(t.violations).toEqual([]);
    c.dispose();
  });
});
