import {
  EpochGuard,
  SinvalInvalidator,
  type EpochGuardOptions,
  type SinvalDeps,
  type SinvalSignalSource,
  type SinvalTiming,
} from '@sinvaljs/client';
import type { EventDefinition, ScopeInput, ScopeSchema, SinvalContract } from '@sinvaljs/core';
import { createContext, createElement, useContext, useEffect, type ReactNode } from 'react';
import useSWR, {
  unstable_serialize,
  useSWRConfig,
  type Key,
  type SWRConfiguration,
  type SWRResponse,
} from 'swr';

export type { SinvalDeps } from '@sinvaljs/client';

/** The parts of SWR's configuration the bridge uses, from `useSWRConfig()`. */
export interface SinvalSWRCache {
  readonly cache: { get(key: string): { data?: unknown } | undefined };
  readonly mutate: (key: Key, data?: unknown, options?: { revalidate?: boolean }) => unknown;
}

export interface SinvalSWROptions {
  /** Usually a `SinvalEventSource`. */
  readonly source: SinvalSignalSource;
  /**
   * Fence responses by epoch (ADR-005), for fetchers wrapped with `bridge.fetcher`. Default
   * true; pass options to tune the guard, or false to turn it off.
   */
  readonly fence?: boolean | EpochGuardOptions;
  /** Called after the data cached for revoked scopes has been cleared. */
  readonly onRevoked?: (scopes: readonly string[]) => void;
  /** Coalescing window for invalidations. Default 150 ms. */
  readonly coalesceMs?: number;
  /** Random extra delay per flush, per client, to spread refetches. Default 300 ms. */
  readonly jitterMs?: number;
  readonly timing?: SinvalTiming;
}

interface Entry {
  readonly key: Key;
  deps: SinvalDeps;
  count: number;
}

/**
 * Connects a hint stream to SWR: keys register what they depend on, and each coalesced flush
 * revalidates (`mutate(key)`) the keys a hint affects. `useSinvalSWR` registers for you.
 */
export class SinvalSWRBridge {
  /** The epoch guard, when fencing is on. */
  readonly guard: EpochGuard | null;
  private readonly entries = new Map<string, Entry>();
  private readonly invalidator: SinvalInvalidator;
  private swr: SinvalSWRCache | null = null;

  constructor(options: SinvalSWROptions) {
    const fence = options.fence ?? true;
    const timing = options.timing === undefined ? {} : { timing: options.timing };
    this.guard =
      fence === false ? null : new EpochGuard(fence === true ? timing : { ...timing, ...fence });
    this.invalidator = new SinvalInvalidator({
      source: options.source,
      ...timingOptions(options),
      onInvalidate: (batch) => {
        for (const entry of [...this.entries.values()]) {
          if (batch.affects(entry.deps)) {
            this.swr?.mutate(entry.key);
          }
        }
      },
      onRevoked: (scopes) => {
        for (const [id, entry] of [...this.entries]) {
          if (entry.deps.scopes.some((s) => scopes.includes(s))) {
            this.guard?.forget(id);
            this.swr?.mutate(entry.key, undefined, { revalidate: false });
          }
        }
        options.onRevoked?.(scopes);
      },
      onFreshConnect: (connect) => {
        for (const [id, entry] of [...this.entries]) {
          if (connect.isBehind(this.guard?.get(id))) {
            this.swr?.mutate(entry.key);
          }
        }
      },
    });
  }

  /** Give the bridge SWR's cache and `mutate`. `SinvalSWRProvider` does this for you. */
  attach(swr: SinvalSWRCache): () => void {
    this.swr = swr;
    return () => {
      if (this.swr === swr) this.swr = null;
    };
  }

  /** Declare that `key` depends on `deps`. Returns the matching unregister. */
  register(key: Key, deps: SinvalDeps): () => void {
    const id = unstable_serialize(key);
    const entry = this.entries.get(id);
    if (entry === undefined) {
      this.entries.set(id, { key, deps, count: 1 });
    } else {
      entry.deps = deps;
      entry.count += 1;
    }
    let done = false;
    return () => {
      if (done) return;
      done = true;
      const current = this.entries.get(id);
      if (current !== undefined && --current.count === 0) {
        this.entries.delete(id);
        this.guard?.forget(id);
      }
    };
  }

  /**
   * Wrap a fetcher that returns `{ data, epoch }` (`epoch` from the `X-Sinval-Epoch` header) so
   * an older response never replaces newer cached data; a concurrent one keeps the cached data
   * and revalidates. Without fencing it simply returns `data`.
   */
  fetcher<K, D>(
    fn: (key: K) => Promise<{ readonly data: D; readonly epoch: string | null | undefined }>,
  ): (key: K) => Promise<D> {
    return async (key) => {
      const { data, epoch } = await fn(key);
      const { guard, swr } = this;
      if (guard === null) return data;
      const id = unstable_serialize(key as Key);
      const cached = swr?.cache.get(id)?.data as D | undefined;
      const decision = guard.decide(id, epoch, cached !== undefined, () => {
        this.swr?.mutate(key as Key);
      });
      return decision === 'accept' ? data : (cached as D);
    };
  }

  /** Revalidate pending invalidations now. */
  flush(): void {
    this.invalidator.flush();
  }

  dispose(): void {
    this.invalidator.dispose();
    this.entries.clear();
    this.swr = null;
  }
}

const SinvalSWRContext = createContext<SinvalSWRBridge | null>(null);

/** Provides `bridge` to `useSinvalSWR`, attached to the SWR cache of the surrounding `SWRConfig`. */
export function SinvalSWRProvider(props: {
  readonly bridge: SinvalSWRBridge;
  readonly children?: ReactNode;
}): ReactNode {
  const { bridge } = props;
  const { cache, mutate } = useSWRConfig();
  useEffect(
    () => bridge.attach({ cache, mutate: mutate as SinvalSWRCache['mutate'] }),
    [bridge, cache, mutate],
  );
  return createElement(SinvalSWRContext.Provider, { value: bridge }, props.children);
}

export function useSinvalSWRBridge(): SinvalSWRBridge {
  const bridge = useContext(SinvalSWRContext);
  if (bridge === null) {
    throw new Error('useSinvalSWR must be used inside <SinvalSWRProvider>.');
  }
  return bridge;
}

/**
 * `useSWR`, plus `sinval`: what the key depends on. Hints that match revalidate it.
 *
 * ```ts
 * const tasks = useSinvalSWR(['tasks', projectId], fetchTasks, {
 *   sinval: sinval.deps({ scopes: [['project', { projectId }]] }),
 * });
 * ```
 */
export function useSinvalSWR<D = unknown, E = unknown>(
  key: Key,
  fetcher: ((key: never) => D | Promise<D>) | null,
  config: SWRConfiguration<D, E> & { readonly sinval: SinvalDeps },
): SWRResponse<D, E> {
  const bridge = useSinvalSWRBridge();
  const { sinval, ...swrConfig } = config;
  const id = key === null || key === undefined || key === false ? null : unstable_serialize(key);
  const depsId = JSON.stringify(sinval);
  useEffect(() => {
    if (id === null) return undefined;
    return bridge.register(key, sinval);
    // `key` and `sinval` are compared by their serialized forms.
  }, [bridge, id, depsId]);
  return useSWR<D, E>(key, fetcher as never, swrConfig);
}

type ScopeNameOf<TScopes extends Record<string, ScopeSchema>> = Extract<keyof TScopes, string>;

export interface SinvalSWRHelpers<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<ScopeNameOf<TScopes>>>,
> {
  /** `SinvalDeps` from contract scopes, with params checked by the contract's schema. */
  deps(input: {
    readonly scopes: readonly {
      [S in ScopeNameOf<TScopes>]: readonly [scope: S, params: ScopeInput<TScopes[S]>];
    }[ScopeNameOf<TScopes>][];
    readonly events?: readonly Extract<keyof TEvents, string>[];
    readonly entityId?: string;
  }): SinvalDeps;
}

/** Typed deps from a contract. */
export function createSinvalSWRHelpers<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<ScopeNameOf<TScopes>>>,
>(contract: SinvalContract<TScopes, TEvents>): SinvalSWRHelpers<TScopes, TEvents> {
  return {
    deps: ({ scopes, events, entityId }) => ({
      scopes: scopes.map(([scope, params]) => contract.encodeScope(scope, params)),
      ...(events === undefined ? {} : { events }),
      ...(entityId === undefined ? {} : { entityId }),
    }),
  };
}

/** The coalescing and timing options that are set (exactOptionalPropertyTypes). */
function timingOptions(o: {
  readonly coalesceMs?: number;
  readonly jitterMs?: number;
  readonly timing?: SinvalTiming;
}): { coalesceMs?: number; jitterMs?: number; timing?: SinvalTiming } {
  return {
    ...(o.coalesceMs === undefined ? {} : { coalesceMs: o.coalesceMs }),
    ...(o.jitterMs === undefined ? {} : { jitterMs: o.jitterMs }),
    ...(o.timing === undefined ? {} : { timing: o.timing }),
  };
}
