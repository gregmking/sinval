import { describe, expect, it } from 'vitest';
import { parsePgSnapshot, type SinvalWireHint } from '@sinvaljs/core';
import type { SinvalSourceListeners } from './event-source.js';
import {
  EpochGuard,
  SinvalInvalidator,
  matchesDeps,
  type SinvalFreshConnect,
  type SinvalInvalidationBatch,
  type SinvalSignalSource,
} from './invalidator.js';
import type { SinvalTiming } from './timing.js';

class FakeSource implements SinvalSignalSource {
  private readonly listeners = new Map<string, Set<(arg: never) => void>>();
  on<K extends keyof SinvalSourceListeners>(event: K, listener: SinvalSourceListeners[K]) {
    const set = this.listeners.get(event) ?? new Set();
    set.add(listener);
    this.listeners.set(event, set);
    return () => {
      set.delete(listener);
    };
  }
  emit<K extends keyof SinvalSourceListeners>(
    event: K,
    arg: Parameters<SinvalSourceListeners[K]>[0],
  ): void {
    for (const l of this.listeners.get(event) ?? []) (l as (a: typeof arg) => void)(arg);
  }
  get listenerCount(): number {
    return [...this.listeners.values()].reduce((n, s) => n + s.size, 0);
  }
}

/** Timers run only when `run()` is called; randomness is fixed. */
class ManualTiming implements SinvalTiming {
  private timers: { fn: () => void; ms: number }[] = [];
  now = () => 0;
  random = () => 0;
  setTimeout = (fn: () => void, ms: number) => {
    const t = { fn, ms };
    this.timers.push(t);
    return t;
  };
  clearTimeout = (h: unknown) => {
    this.timers = this.timers.filter((t) => t !== h);
  };
  get delays(): number[] {
    return this.timers.map((t) => t.ms);
  }
  run(): void {
    const due = this.timers;
    this.timers = [];
    for (const t of due) t.fn();
  }
}

const hint = (scopeKey: string, eventType = 'item.changed', entityId: string | null = null) =>
  ({ scopeKey, eventType, entityId }) satisfies SinvalWireHint;

describe('matchesDeps', () => {
  it('matches on scope, then optional events and entity', () => {
    expect(matchesDeps(hint('p:id=1'), { scopes: ['p:id=1'] })).toBe(true);
    expect(matchesDeps(hint('p:id=2'), { scopes: ['p:id=1'] })).toBe(false);
    expect(matchesDeps(hint('p:id=1'), undefined)).toBe(false);
    expect(matchesDeps(hint('p:id=1', 'a'), { scopes: ['p:id=1'], events: ['b'] })).toBe(false);
    expect(matchesDeps(hint('p:id=1', 'b'), { scopes: ['p:id=1'], events: ['b'] })).toBe(true);
    expect(matchesDeps(hint('p:id=1', 'a', 'x'), { scopes: ['p:id=1'], entityId: 'y' })).toBe(
      false,
    );
    expect(matchesDeps(hint('p:id=1', 'a', 'y'), { scopes: ['p:id=1'], entityId: 'y' })).toBe(true);
    // A hint without an entity concerns the whole scope.
    expect(matchesDeps(hint('p:id=1', 'a', null), { scopes: ['p:id=1'], entityId: 'y' })).toBe(
      true,
    );
  });
});

describe('SinvalInvalidator', () => {
  it('coalesces a burst into one deduplicated batch', () => {
    const source = new FakeSource();
    const timing = new ManualTiming();
    const batches: SinvalInvalidationBatch[] = [];
    new SinvalInvalidator({ source, timing, onInvalidate: (b) => batches.push(b) });

    for (let i = 0; i < 50; i++) source.emit('hint', hint('p:id=1', 'item.changed', 'e1'));
    source.emit('hint', hint('p:id=2'));
    source.emit('resync', { scopes: ['p:id=3'], reason: 'retention_expired' });
    expect(timing.delays).toEqual([150]); // one timer for the whole burst
    timing.run();

    expect(batches).toHaveLength(1);
    const batch = batches[0]!;
    expect(batch.hints).toHaveLength(2);
    expect(batch.affects({ scopes: ['p:id=1'] })).toBe(true);
    expect(batch.affects({ scopes: ['p:id=2'] })).toBe(true);
    expect(batch.affects({ scopes: ['p:id=3'] })).toBe(true); // resync covers the whole scope
    expect(batch.resyncs({ scopes: ['p:id=1'] })).toBe(false);
    expect(batch.affects({ scopes: ['p:id=4'] })).toBe(false);
    expect(batch.affects(undefined)).toBe(false);
  });

  it('passes raw hints to listeners before coalescing, and revocations straight through', () => {
    const source = new FakeSource();
    const revoked: (readonly string[])[] = [];
    const inv = new SinvalInvalidator({
      source,
      timing: new ManualTiming(),
      onInvalidate: () => undefined,
      onRevoked: (s) => revoked.push(s),
    });
    const raw: SinvalWireHint[] = [];
    const off = inv.onHint((h) => raw.push(h));
    source.emit('hint', hint('p:id=1'));
    off();
    source.emit('hint', hint('p:id=2'));
    source.emit('revoked', ['p:id=1']);
    expect(raw.map((h) => h.scopeKey)).toEqual(['p:id=1']);
    expect(revoked).toEqual([['p:id=1']]);
  });

  it('reports fresh connections with their starting snapshot, and ignores resumed ones', () => {
    const source = new FakeSource();
    const connects: SinvalFreshConnect[] = [];
    new SinvalInvalidator({
      source,
      timing: new ManualTiming(),
      onInvalidate: () => undefined,
      onFreshConnect: (c) => connects.push(c),
    });
    source.emit('open', { resumed: true, cursor: 'v1:100:100:' });
    expect(connects).toHaveLength(0);

    source.emit('open', { resumed: false, cursor: 'v1:100:100:' });
    const c = connects[0]!;
    expect(c.start).not.toBeNull();
    expect(c.isBehind(undefined)).toBe(true); // unfenced data: unknown, so refetch
    expect(c.isBehind(parsePgSnapshot('90:90:'))).toBe(true);
    expect(c.isBehind(parsePgSnapshot('100:100:'))).toBe(false);
    expect(c.isBehind(parsePgSnapshot('120:120:'))).toBe(false);

    // A compact or malformed cursor gives no exact start: everything is treated as behind.
    source.emit('open', { resumed: false, cursor: 'v1x:100' });
    source.emit('open', { resumed: false, cursor: 'garbage' });
    expect(connects[1]!.start).toBeNull();
    expect(connects[2]!.isBehind(parsePgSnapshot('120:120:'))).toBe(true);
  });

  it('stops listening when disposed', () => {
    const source = new FakeSource();
    const timing = new ManualTiming();
    let flushed = 0;
    const inv = new SinvalInvalidator({ source, timing, onInvalidate: () => flushed++ });
    source.emit('hint', hint('p:id=1'));
    inv.dispose();
    timing.run();
    source.emit('hint', hint('p:id=1'));
    expect(flushed).toBe(0);
    expect(source.listenerCount).toBe(0);
  });

  it('flushes on demand', () => {
    const source = new FakeSource();
    let flushed = 0;
    const inv = new SinvalInvalidator({
      source,
      timing: new ManualTiming(),
      onInvalidate: () => flushed++,
    });
    source.emit('hint', hint('p:id=1'));
    inv.flush();
    expect(flushed).toBe(1);
  });
});

describe('EpochGuard', () => {
  const older = 'e1:100:100:';
  const newer = 'e1:110:110:';
  // Concurrent with `newer`: each sees a transaction (105 vs 108) the other does not.
  const a = 'e1:105:110:108';
  const b = 'e1:105:110:105,107';

  it('accepts newer data and drops strictly older data', () => {
    const guard = new EpochGuard({ timing: new ManualTiming() });
    const refetch = () => undefined;
    expect(guard.decide('k', newer, false, refetch)).toBe('accept');
    expect(guard.decide('k', older, true, refetch)).toBe('stale');
    expect(guard.get('k')).toEqual(parsePgSnapshot('110:110:'));
  });

  it('accepts anything when nothing is cached', () => {
    const guard = new EpochGuard({ timing: new ManualTiming() });
    guard.decide('k', newer, false, () => undefined);
    expect(guard.decide('k', older, false, () => undefined)).toBe('accept');
  });

  it('refetches on concurrent data, then gives up after the limit', () => {
    const timing = new ManualTiming();
    const guard = new EpochGuard({ timing, maxConcurrentRefetches: 2 });
    let refetches = 0;
    const refetch = () => refetches++;
    expect(guard.decide('k', a, false, refetch)).toBe('accept');
    expect(guard.decide('k', b, true, refetch)).toBe('concurrent');
    expect(guard.decide('k', b, true, refetch)).toBe('concurrent');
    timing.run();
    expect(refetches).toBe(2);
    expect(guard.decide('k', b, true, refetch)).toBe('accept'); // a misbehaving backend
    expect(guard.get('k')).toEqual(parsePgSnapshot('105:110:105,107'));
  });

  it('forgets a key, and treats unfenced data as clearing the epoch', () => {
    const guard = new EpochGuard({ timing: new ManualTiming() });
    guard.decide('k', newer, false, () => undefined);
    guard.forget('k');
    expect(guard.get('k')).toBeUndefined();
    guard.decide('k', newer, false, () => undefined);
    expect(guard.decide('k', null, true, () => undefined)).toBe('accept');
    expect(guard.get('k')).toBeUndefined();
  });
});
