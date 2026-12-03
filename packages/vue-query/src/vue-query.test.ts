import { describe, expect, it } from 'vitest';
import type { SinvalSourceListeners, SinvalSourceStatus } from '@sinvaljs/client';
import type { SinvalWireHint } from '@sinvaljs/core';
import { QueryClient } from '@tanstack/vue-query';
import { createApp, effectScope, nextTick, ref } from 'vue';
import {
  SinvalPlugin,
  createSinvalBridge,
  type SinvalQueryBridge,
  useSinvalBridge,
  useSinvalCutover,
  useSinvalStatus,
  type CutoverOptions,
} from './index.js';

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
  setStatus(status: SinvalSourceStatus) {
    this.status = status;
    this.emit('status', status);
  }
  listeners(event: string): number {
    return this.l.get(event)?.size ?? 0;
  }
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** Run `fn` inside an app's injection context and an effect scope, as a component setup would. */
function withApp<T>(bridge: SinvalQueryBridge | null, fn: () => T) {
  const app = createApp({});
  if (bridge !== null) app.use(SinvalPlugin, { bridge });
  const scope = effectScope();
  const result = app.runWithContext(() => scope.run(fn)) as T;
  return {
    result,
    stop: () => {
      scope.stop();
    },
  };
}

describe('@sinvaljs/vue-query', () => {
  it('useSinvalStatus follows the source and unsubscribes with its scope', () => {
    const source = new FakeSource();
    const { result: status, stop } = withApp(null, () => useSinvalStatus(source));
    expect(status.value).toBe('connecting');
    source.setStatus('open');
    expect(status.value).toBe('open');
    stop();
    expect(source.listeners('status')).toBe(0);
  });

  it('useSinvalBridge needs the plugin', () => {
    expect(() => withApp(null, () => useSinvalBridge())).toThrow(/SinvalPlugin/);
    const source = new FakeSource();
    const bridge = createSinvalBridge(new QueryClient(), { source });
    expect(withApp(bridge, () => useSinvalBridge()).result).toBe(bridge);
    bridge.dispose();
  });

  it('useSinvalCutover hands off after the commit hint, and follows option changes', async () => {
    const source = new FakeSource();
    const queryClient = new QueryClient();
    const bridge = createSinvalBridge(queryClient, { source });
    let fetches = 0;
    const runId = ref('r1');
    const streamDone = ref(false);
    const options = (): CutoverOptions => ({
      queryKey: ['run', runId.value],
      queryFn: async () => ({ run: runId.value, fetch: ++fetches }),
      entityId: runId.value,
      events: ['run.committed'],
      streamDone: streamDone.value,
    });
    const { result: cutover, stop } = withApp(bridge, () => useSinvalCutover(options));
    const commit = (entityId: string) => {
      source.emit('hint', {
        scopeKey: 'run:id=1',
        eventType: 'run.committed',
        entityId,
      } satisfies SinvalWireHint);
    };

    expect(cutover.value.phase).toBe('streaming');
    streamDone.value = true;
    await nextTick();
    expect(cutover.value.phase).toBe('awaiting_commit');
    expect(cutover.value.showStream).toBe(true);

    commit('other-run'); // ignored
    commit('r1');
    await sleep(20);
    expect(cutover.value.phase).toBe('handed_off');
    expect(cutover.value.showStream).toBe(false);
    expect(queryClient.getQueryData(['run', 'r1'])).toEqual({ run: 'r1', fetch: 1 });

    // A new run: a fresh controller that starts from the current stream state.
    streamDone.value = false;
    runId.value = 'r2';
    await nextTick();
    expect(cutover.value.phase).toBe('streaming');

    stop();
    commit('r2');
    streamDone.value = true;
    await sleep(20);
    expect(cutover.value.phase).toBe('streaming'); // disposed with its scope
    bridge.dispose();
  });
});
