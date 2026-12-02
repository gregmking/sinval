// @vitest-environment jsdom
import { describe, expect, it } from 'vitest';
import { type SinvalSourceListeners, type SinvalSourceStatus } from '@sinval/client';
import {
  SinvalProvider,
  SinvalQueryBridge,
  useSinvalCutover,
  useSinvalStatus,
} from '@sinval/react-query';
import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query';
import { act, createElement, type ReactNode } from 'react';
import { createRoot } from 'react-dom/client';

(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;

// The workspace typechecks without the DOM lib (so library code cannot use DOM APIs by accident);
// declare just the part of jsdom this test touches.
interface TestElement {
  textContent: string | null;
  querySelector(selector: string): (TestElement & { dataset: Record<string, string> }) | null;
}
const document = (
  globalThis as unknown as { document: { createElement(tag: string): TestElement } }
).document;
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

class FakeSource {
  status: SinvalSourceStatus = 'connecting';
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
  setStatus(s: SinvalSourceStatus) {
    this.status = s;
    this.emit('status', s);
  }
}

describe('React hooks', () => {
  it('useSinvalCutover renders the stream until the committed row is cached, with no blank frame', async () => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const source = new FakeSource();
    const bridge = new SinvalQueryBridge(queryClient, { source });
    let db = { status: 'running', output: '' };
    const rendered: string[] = [];

    function Run(props: { tokens: string; done: boolean }): ReactNode {
      const run = useQuery({
        queryKey: ['run', 'r1'],
        queryFn: async () => {
          await sleep(5);
          return { ...db };
        },
      });
      const { showStream, isHandingOff } = useSinvalCutover({
        queryKey: ['run', 'r1'],
        entityId: 'r1',
        events: ['run.committed'],
        streamDone: props.done,
      });
      const status = useSinvalStatus(source);
      const text = showStream
        ? `stream:${props.tokens}${isHandingOff ? ' (saving)' : ''}`
        : `db:${run.data?.status}:${run.data?.output}`;
      rendered.push(text);
      return createElement('p', { 'data-status': status }, text);
    }

    const container = document.createElement('div');
    const root = createRoot(container);
    const render = (tokens: string, done: boolean) =>
      act(async () => {
        root.render(
          createElement(
            QueryClientProvider,
            { client: queryClient },
            createElement(SinvalProvider, { bridge }, createElement(Run, { tokens, done })),
          ),
        );
      });

    await render('Hel', false);
    await render('Hello', false);
    await act(async () => {
      source.setStatus('open');
      await sleep(20);
    });
    expect(container.querySelector('p')!.dataset.status).toBe('open');
    await render('Hello world', true);
    expect(container.textContent).toBe('stream:Hello world (saving)');

    // The agent commits the final row and emits the commit event in one transaction.
    await act(async () => {
      db = { status: 'completed', output: 'Hello world' };
      source.emit('hint', {
        scopeKey: 'workspace:workspaceId=1',
        eventType: 'run.committed',
        entityId: 'r1',
      });
      await sleep(50);
    });
    expect(container.textContent).toBe('db:completed:Hello world');
    // Never a blank or a pre-commit database frame.
    expect(rendered.filter((t) => t.startsWith('db:') && t !== 'db:completed:Hello world')).toEqual(
      [],
    );
    expect(rendered.every((t) => t.length > 0)).toBe(true);

    await act(async () => {
      root.unmount();
    });
    bridge.dispose();
  });
});
