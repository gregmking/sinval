import { describe, expect, it } from 'vitest';
import { z } from 'zod';
import type { SinvalOpenEvent, SinvalSourceListeners } from '@sinvaljs/client';
import { defineSinvalContract, type SinvalWireHint } from '@sinvaljs/core';
import { configureStore } from '@reduxjs/toolkit';
import { createApi } from '@reduxjs/toolkit/query';
import { SINVAL_TAG_TYPE, connectSinval, createSinvalTags, sinvalTag } from './index.js';

const contract = defineSinvalContract({
  scopes: { project: z.object({ projectId: z.string() }) },
  events: { 'task.changed': { scope: 'project', hasEntityId: true } },
});
const tags = createSinvalTags(contract);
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

function setup(options: { refetchOnFreshConnect?: boolean } = {}) {
  const calls: string[] = [];
  let served = 0;
  const api = createApi({
    reducerPath: 'api',
    tagTypes: [SINVAL_TAG_TYPE, 'Other'],
    baseQuery: (arg: string) => {
      calls.push(arg);
      served += 1;
      return { data: `${arg}#${served}` };
    },
    endpoints: (build) => ({
      tasks: build.query<string, string>({
        query: (projectId) => `tasks:${projectId}`,
        providesTags: (_r, _e, projectId) => [tags.tag('project', { projectId })],
      }),
      other: build.query<string, undefined>({
        query: () => 'other',
        providesTags: ['Other'],
      }),
    }),
  });
  const store = configureStore({
    reducer: { [api.reducerPath]: api.reducer },
    middleware: (gdm) => gdm().concat(api.middleware),
  });
  const source = new FakeSource();
  const revoked: string[][] = [];
  const connection = connectSinval({
    api,
    dispatch: store.dispatch,
    source,
    coalesceMs: 0,
    jitterMs: 0,
    onRevoked: (s) => revoked.push([...s]),
    ...options,
  });
  const subs = [
    store.dispatch(api.endpoints.tasks.initiate('p1')),
    store.dispatch(api.endpoints.tasks.initiate('p2')),
    store.dispatch(api.endpoints.other.initiate(undefined)),
  ];
  const settle = async () => {
    connection.flush();
    for (let i = 0; i < 5; i++) await new Promise((r) => setTimeout(r, 0));
  };
  return { api, store, source, connection, calls, revoked, subs, settle };
}

describe('@sinvaljs/rtk-query', () => {
  it('builds tags from scope keys and from the contract', () => {
    expect(sinvalTag(P1)).toEqual({ type: 'Sinval', id: 'project:projectId=p1' });
    expect(tags.tag('project', { projectId: 'p1' })).toEqual(sinvalTag(P1));
    // @ts-expect-error: params are checked against the contract
    expect(() => tags.tag('project', { id: 'p1' })).toThrow(/Invalid params/);
  });

  it('a hint refetches the queries providing its scope tag, and only those', async () => {
    const t = setup();
    await t.settle();
    const before = t.api.endpoints.tasks.select('p1')(t.store.getState()).data;
    t.calls.length = 0;
    t.source.hint({ scopeKey: P1, eventType: 'task.changed', entityId: 't1' });
    t.source.hint({ scopeKey: P1, eventType: 'task.changed', entityId: 't2' });
    await t.settle();
    expect(t.calls).toEqual(['tasks:p1']);
    expect(t.api.endpoints.tasks.select('p1')(t.store.getState()).data).toBe('tasks:p1#4');
    expect(before).toBe('tasks:p1#1');
    t.connection.dispose();
  });

  it('resync and revocation invalidate their scopes; revocation also calls onRevoked', async () => {
    const t = setup();
    await t.settle();
    t.calls.length = 0;
    t.source.emit('resync', { scopes: [P2], reason: 'retention_expired' });
    await t.settle();
    expect(t.calls).toEqual(['tasks:p2']);
    t.source.emit('revoked', [P1]);
    await t.settle();
    expect(t.calls).toEqual(['tasks:p2', 'tasks:p1']);
    expect(t.revoked).toEqual([[P1]]);
    t.connection.dispose();
  });

  it('a fresh connection refetches every sinval-tagged query, unless turned off', async () => {
    const open = { resumed: false, cursor: null } as unknown as SinvalOpenEvent;
    const t = setup();
    await t.settle();
    t.calls.length = 0;
    t.source.emit('open', open);
    await t.settle();
    expect(t.calls.sort()).toEqual(['tasks:p1', 'tasks:p2']);
    t.calls.length = 0;
    t.source.emit('open', { ...open, resumed: true });
    await t.settle();
    expect(t.calls).toEqual([]);
    t.connection.dispose();

    const off = setup({ refetchOnFreshConnect: false });
    await off.settle();
    off.calls.length = 0;
    off.source.emit('open', open);
    await off.settle();
    expect(off.calls).toEqual([]);
    off.connection.dispose();
  });

  it('stops after dispose', async () => {
    const t = setup();
    await t.settle();
    t.calls.length = 0;
    t.connection.dispose();
    t.source.hint({ scopeKey: P1, eventType: 'task.changed', entityId: null });
    await t.settle();
    expect(t.calls).toEqual([]);
  });
});
