// @vitest-environment jsdom
import { describe, expect, it } from 'vitest';
import type { SinvalSourceListeners } from '@sinvaljs/client';
import { SinvalSWRBridge, SinvalSWRProvider, useSinvalSWR } from '@sinvaljs/swr';
import { act, createElement, type ReactNode } from 'react';
import { createRoot } from 'react-dom/client';
import { SWRConfig } from 'swr';

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

// The workspace typechecks without the DOM lib; declare the part of jsdom this test touches.
type Container = Parameters<typeof createRoot>[0] & { textContent: string | null };
const document = (globalThis as unknown as { document: { createElement(tag: string): Container } })
  .document;

const P1 = 'project:projectId=p1';
const P2 = 'project:projectId=p2';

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
}

const settle = () =>
  act(async () => {
    for (let i = 0; i < 5; i++) await new Promise((r) => setTimeout(r, 5));
  });

describe('@sinvaljs/swr with real SWR and React', () => {
  it('a matching hint revalidates the key, other scopes do not, and a revocation clears it', async () => {
    const source = new FakeSource();
    const bridge = new SinvalSWRBridge({ source, coalesceMs: 0, jitterMs: 0 });
    const served = new Map<string, number>();

    function Tasks(props: { projectId: string }): ReactNode {
      const { data } = useSinvalSWR(
        ['tasks', props.projectId],
        bridge.fetcher(async ([, projectId]: readonly [string, string]) => {
          const n = (served.get(projectId) ?? 0) + 1;
          served.set(projectId, n);
          return { data: `${projectId}#${n}`, epoch: null };
        }),
        { sinval: { scopes: [`project:projectId=${props.projectId}`] } },
      );
      return createElement('li', null, data ?? 'none');
    }
    function App(): ReactNode {
      const children = [
        createElement(Tasks, { key: 'p1', projectId: 'p1' }),
        createElement(Tasks, { key: 'p2', projectId: 'p2' }),
      ];
      return createElement(
        SWRConfig,
        { value: { provider: () => new Map(), dedupingInterval: 0 } },
        createElement(SinvalSWRProvider, { bridge }, createElement('ul', null, children)),
      );
    }

    const container = document.createElement('div');
    const root = createRoot(container);
    const text = () => container.textContent ?? '';
    await act(async () => {
      root.render(createElement(App));
    });
    await settle();
    expect(text()).toBe('p1#1p2#1');

    source.emit('hint', { scopeKey: P1, eventType: 'task.changed', entityId: 't1' });
    await settle();
    expect(text()).toBe('p1#2p2#1');

    source.emit('revoked', [P2]);
    await settle();
    expect(text()).toBe('p1#2none');
    expect(served.get('p2')).toBe(1); // cleared without a refetch

    await act(async () => {
      root.unmount();
    });
    bridge.dispose();
  });
});
