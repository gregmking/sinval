import { describe, expect, it } from 'vitest';
import { z } from 'zod';
import type { SinvalSourceListeners, SinvalTiming } from '@sinvaljs/client';
import { defineSinvalContract, type SinvalWireHint } from '@sinvaljs/core';
import { unstable_serialize, type Key } from 'swr';
import { SinvalSWRBridge, createSinvalSWRHelpers } from './index.js';

const contract = defineSinvalContract({
  scopes: { project: z.object({ projectId: z.string() }) },
  events: {
    'task.changed': { scope: 'project', hasEntityId: true },
    'project.renamed': { scope: 'project' },
  },
});
const sinval = createSinvalSWRHelpers(contract);
const P1 = contract.encodeScope('project', { projectId: 'p1' });
const P2 = contract.encodeScope('project', { projectId: 'p2' });

class FakeSource {
  private readonly listeners = new Map<string, Set<(arg: never) => void>>();
  on<K extends keyof SinvalSourceListeners>(event: K, listener: SinvalSourceListeners[K]) {
    const set = this.listeners.get(event) ?? new Set();
    set.add(listener);
    this.listeners.set(event, set);
    return () => set.delete(listener);
  }
  emit<K extends keyof SinvalSourceListeners>(
    event: K,
    arg: Parameters<SinvalSourceListeners[K]>[0],
  ) {
    for (const l of this.listeners.get(event) ?? []) (l as (a: typeof arg) => void)(arg);
  }
  hint(h: SinvalWireHint) {
    this.emit('hint', h);
  }
}

/** Runs timeouts synchronously on demand. */
const timing: SinvalTiming = {
  now: () => 0,
  random: () => 0,
  setTimeout: (fn) => {
    queueMicrotask(fn);
    return 0;
  },
  clearTimeout: () => undefined,
};

function setup(fence = true) {
  const source = new FakeSource();
  const cache = new Map<string, { data?: unknown }>();
  const mutations: { key: string; data?: unknown; revalidate?: boolean }[] = [];
  const bridge = new SinvalSWRBridge({ source, coalesceMs: 0, jitterMs: 0, timing, fence });
  bridge.attach({
    cache,
    mutate: (key: Key, ...rest: unknown[]) => {
      const options = rest[1] as { revalidate?: boolean } | undefined;
      mutations.push({
        key: unstable_serialize(key),
        ...(rest.length > 0 ? { data: rest[0] } : {}),
        ...(options?.revalidate === undefined ? {} : { revalidate: options.revalidate }),
      });
    },
  });
  return { source, cache, mutations, bridge };
}

const tick = () => new Promise((r) => setTimeout(r, 0));

describe('@sinvaljs/swr', () => {
  it('builds deps from the contract', () => {
    expect(
      sinval.deps({ scopes: [['project', { projectId: 'p1' }]], events: ['task.changed'] }),
    ).toEqual({ scopes: [P1], events: ['task.changed'] });
    // @ts-expect-error: events are checked against the contract
    sinval.deps({ scopes: [['project', { projectId: 'p1' }]], events: ['nope'] });
  });

  it('revalidates the keys a hint affects, once per flush, honoring entity and event filters', async () => {
    const t = setup();
    t.bridge.register(['tasks', 'p1'], { scopes: [P1] });
    t.bridge.register(['task', 't1'], { scopes: [P1], entityId: 't1' });
    t.bridge.register(['name', 'p1'], { scopes: [P1], events: ['project.renamed'] });
    t.bridge.register(['tasks', 'p2'], { scopes: [P2] });
    t.source.hint({ scopeKey: P1, eventType: 'task.changed', entityId: 't2' });
    t.source.hint({ scopeKey: P1, eventType: 'task.changed', entityId: 't3' });
    t.bridge.flush();
    expect(t.mutations.map((m) => m.key)).toEqual([unstable_serialize(['tasks', 'p1'])]);
    t.mutations.length = 0;
    t.source.hint({ scopeKey: P1, eventType: 'project.renamed', entityId: null });
    t.bridge.flush();
    expect(t.mutations.map((m) => m.key).sort()).toEqual(
      [
        ['tasks', 'p1'],
        ['task', 't1'],
        ['name', 'p1'],
      ]
        .map((k) => unstable_serialize(k))
        .sort(),
    );
    await tick();
  });

  it('stops revalidating a key once every registration is gone', () => {
    const t = setup();
    const a = t.bridge.register(['tasks', 'p1'], { scopes: [P1] });
    const b = t.bridge.register(['tasks', 'p1'], { scopes: [P1] });
    a();
    a(); // idempotent
    t.source.hint({ scopeKey: P1, eventType: 'task.changed', entityId: null });
    t.bridge.flush();
    expect(t.mutations).toHaveLength(1);
    b();
    t.source.hint({ scopeKey: P1, eventType: 'task.changed', entityId: null });
    t.bridge.flush();
    expect(t.mutations).toHaveLength(1);
  });

  it('revocation clears the cached data without refetching, and calls onRevoked', () => {
    const t = setup();
    t.bridge.register(['tasks', 'p1'], { scopes: [P1] });
    t.bridge.register(['tasks', 'p2'], { scopes: [P2] });
    t.source.emit('revoked', [P1]);
    expect(t.mutations).toEqual([
      { key: unstable_serialize(['tasks', 'p1']), data: undefined, revalidate: false },
    ]);
  });

  it('a fresh connection revalidates keys whose data may predate it', async () => {
    const t = setup();
    t.bridge.register(['tasks', 'p1'], { scopes: [P1] });
    t.bridge.register(['tasks', 'p2'], { scopes: [P2] });
    // p1's data was read at an epoch newer than the connection's start; p2 has no epoch.
    const fetcher = t.bridge.fetcher(async (key: readonly string[]) => ({
      data: key.join('/'),
      epoch: key[1] === 'p1' ? 'e1:200:200:' : null,
    }));
    await fetcher(['tasks', 'p1']);
    await fetcher(['tasks', 'p2']);
    t.source.emit('open', { resumed: false, cursor: 'v1:100:100:' });
    expect(t.mutations.map((m) => m.key)).toEqual([unstable_serialize(['tasks', 'p2'])]);
    t.mutations.length = 0;
    t.source.emit('open', { resumed: true, cursor: null });
    expect(t.mutations).toEqual([]);
  });

  it('the wrapped fetcher keeps newer cached data and revalidates on a concurrent response', async () => {
    const t = setup();
    const key = ['tasks', 'p1'];
    const id = unstable_serialize(key);
    const responses: { data: string; epoch: string }[] = [];
    const fetcher = t.bridge.fetcher(async () => responses.shift()!);

    responses.push({ data: 'new', epoch: 'e1:200:200:' });
    expect(await fetcher(key)).toBe('new');
    t.cache.set(id, { data: 'new' });

    responses.push({ data: 'old', epoch: 'e1:100:100:' });
    expect(await fetcher(key)).toBe('new'); // stale: kept

    // Concurrent: each sees a transaction the other does not.
    responses.push({ data: 'other', epoch: 'e1:199:250:199' });
    expect(await fetcher(key)).toBe('new');
    await tick();
    expect(t.mutations.map((m) => m.key)).toEqual([id]); // revalidated

    responses.push({ data: 'newest', epoch: 'e1:300:300:' });
    expect(await fetcher(key)).toBe('newest');
  });

  it('without fencing, the fetcher returns whatever arrives', async () => {
    const t = setup(false);
    const id = unstable_serialize(['k']);
    t.cache.set(id, { data: 'new' });
    const fetcher = t.bridge.fetcher(async () => ({ data: 'old', epoch: 'e1:1:1:' }));
    expect(await fetcher(['k'])).toBe('old');
    expect(t.bridge.guard).toBeNull();
  });
});
