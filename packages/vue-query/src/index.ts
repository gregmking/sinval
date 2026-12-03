// Vue bindings for sinval with TanStack Query. Everything framework-neutral (the bridge, the
// cutover controller, contract helpers) is re-exported from @sinvaljs/tanstack-query.
import type { SinvalSourceListeners, SinvalSourceStatus } from '@sinvaljs/client';
import {
  SinvalCutover,
  initialCutoverState,
  type CutoverOptions,
  type CutoverState,
  SinvalQueryBridge,
  type SinvalQueryBridgeOptions,
} from '@sinvaljs/tanstack-query';
import { hashKey, type QueryClient as VueQueryClient } from '@tanstack/vue-query';
import {
  inject,
  onScopeDispose,
  provide,
  readonly,
  shallowRef,
  toValue,
  watch,
  type App,
  type InjectionKey,
  type MaybeRefOrGetter,
  type Ref,
} from 'vue';

export * from '@sinvaljs/tanstack-query';

type CoreQueryClient = ConstructorParameters<typeof SinvalQueryBridge>[0];

export const SINVAL_BRIDGE_KEY: InjectionKey<SinvalQueryBridge> = Symbol('sinval-bridge');

/**
 * `new SinvalQueryBridge(queryClient, options)` for Vue Query's `QueryClient`.
 *
 * Vue Query's client extends the core `QueryClient` and widens its method parameters to accept
 * refs, so TypeScript rejects it where a core client is expected. At runtime it is a core client,
 * and the bridge only passes plain values, so the cast is safe.
 */
export function createSinvalBridge(
  queryClient: VueQueryClient,
  options: SinvalQueryBridgeOptions,
): SinvalQueryBridge {
  return new SinvalQueryBridge(queryClient as unknown as CoreQueryClient, options);
}

/**
 * `app.use(SinvalPlugin, { bridge })`: makes the bridge available to `useSinvalBridge` and
 * `useSinvalCutover` in every component.
 */
export const SinvalPlugin = {
  install(app: App, options: { readonly bridge: SinvalQueryBridge }): void {
    app.provide(SINVAL_BRIDGE_KEY, options.bridge);
  },
};

/** Provide a bridge to a component subtree (instead of app-wide with `SinvalPlugin`). */
export function provideSinvalBridge(bridge: SinvalQueryBridge): void {
  provide(SINVAL_BRIDGE_KEY, bridge);
}

export function useSinvalBridge(): SinvalQueryBridge {
  const bridge = inject(SINVAL_BRIDGE_KEY, null);
  if (bridge === null) {
    throw new Error('useSinval* composables need SinvalPlugin or provideSinvalBridge.');
  }
  return bridge;
}

/** The connection status of an event source, for "live" / "reconnecting" indicators. */
export function useSinvalStatus(source: {
  readonly status: SinvalSourceStatus;
  on(event: 'status', listener: SinvalSourceListeners['status']): () => void;
}): Readonly<Ref<SinvalSourceStatus>> {
  const status = shallowRef(source.status);
  const off = source.on('status', (next) => {
    status.value = next;
  });
  onScopeDispose(off);
  return readonly(status);
}

/**
 * Keep showing a live stream until the committed result is in the query cache (ADR-007):
 *
 * ```ts
 * const cutover = useSinvalCutover(() => ({
 *   queryKey: ['run', runId], entityId: runId, events: ['agentRun.committed'],
 *   streamDone: stream.status !== 'streaming',
 * }));
 * // <StreamView v-if="cutover.showStream" /> <RunView v-else :data="run.data" />
 * ```
 *
 * The controller is recreated when the query key, entity, events or scope change; `streamDone`
 * changes are passed to the running controller.
 */
export function useSinvalCutover(
  options: MaybeRefOrGetter<CutoverOptions>,
): Readonly<Ref<CutoverState>> {
  const bridge = useSinvalBridge();
  const state = shallowRef(initialCutoverState(toValue(options).streamDone));
  let controller: SinvalCutover | null = null;
  let unsubscribe: (() => void) | null = null;

  const stop = (): void => {
    unsubscribe?.();
    controller?.dispose();
    unsubscribe = null;
    controller = null;
  };

  watch(
    () => {
      const o = toValue(options);
      return [hashKey(o.queryKey), o.entityId, o.events.join('\u0000'), o.scopeKey ?? ''].join(
        '\u0001',
      );
    },
    () => {
      stop();
      const o = toValue(options);
      const next = new SinvalCutover(bridge.queryClient, bridge, o);
      controller = next;
      state.value = next.getSnapshot();
      unsubscribe = next.subscribe(() => {
        state.value = next.getSnapshot();
      });
    },
    { immediate: true },
  );

  watch(
    () => toValue(options).streamDone,
    (done) => {
      controller?.setStreamDone(done);
    },
  );

  onScopeDispose(stop);
  return readonly(state);
}
