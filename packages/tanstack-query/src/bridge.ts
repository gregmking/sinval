import {
  EpochGuard,
  SinvalInvalidator,
  defaultTiming,
  matchesDeps,
  type EpochFence,
  type SinvalDeps,
  type SinvalFreshConnect,
  type SinvalInvalidationBatch,
  type SinvalSignalSource,
  type SinvalTiming,
} from '@sinvaljs/client';
import type { SinvalWireHint } from '@sinvaljs/core';
import {
  hashKey,
  type Query,
  type QueryClient,
  type QueryFunction,
  type QueryFunctionContext,
  type QueryKey,
} from '@tanstack/query-core';

export type { SinvalSignalSource } from '@sinvaljs/client';

/**
 * What a query depends on, stored in its `meta.sinval`. A hint invalidates the query when its
 * scope matches and, if the query names an entity or event types, those match too.
 */
export type SinvalQueryDeps = SinvalDeps;

/** `meta` for `useQuery`: `useQuery({ queryKey, queryFn, meta: sinvalMeta({ scopes: [key] }) })`. */
export function sinvalMeta(deps: SinvalQueryDeps): { sinval: SinvalQueryDeps } {
  return { sinval: deps };
}

/** A fetched value and the `X-Sinval-Epoch` of the response it came from. */
export interface EpochResult<T> {
  readonly data: T;
  readonly epoch: string | null | undefined;
}

export interface SinvalQueryBridgeOptions {
  readonly source: SinvalSignalSource;
  /** Coalescing window for invalidations. Default 150 ms. */
  readonly coalesceMs?: number;
  /** Random extra delay per flush, per client, to spread refetches. Default 300 ms. */
  readonly jitterMs?: number;
  /** Custom matching; default compares the hint with the query's `meta.sinval`. */
  readonly matches?: (hint: SinvalWireHint, query: Query) => boolean;
  /**
   * What to do with cached queries for a revoked scope. `reset` (default) drops their data and
   * refetches active ones (which will now fail authorization); `remove` drops them from the cache.
   * Either way data the user may no longer see does not stay on screen.
   */
  readonly onRevoked?: 'reset' | 'remove' | ((scopes: readonly string[]) => void);
  /**
   * When a connection starts without a cursor (first load, or a cursor the server refused),
   * invalidate sinval queries whose data is not known to be at least as new as the connection's
   * starting snapshot: writes between their fetch and the subscription would otherwise be missed.
   * Default true.
   */
  readonly catchUpOnFreshConnect?: boolean;
  readonly timing?: SinvalTiming;
}

export function depsOf(query: Query): SinvalQueryDeps | undefined {
  const deps = query.meta?.sinval as SinvalQueryDeps | undefined;
  return deps !== undefined && Array.isArray(deps.scopes) ? deps : undefined;
}

export function defaultMatches(hint: SinvalWireHint, query: Query): boolean {
  return matchesDeps(hint, depsOf(query));
}

/**
 * Connects a sinval event source to a TanStack `QueryClient` (ADR-005). Works with every
 * TanStack Query framework (React, Vue, Svelte, Solid, Angular): it only uses `@tanstack/query-core`.
 *
 * - Hints are coalesced per window, jittered per client, and turned into one
 *   `invalidateQueries` call per flush; each affected active query refetches once.
 * - `resync` invalidates every query of the listed scopes; `revoked` resets (or removes) them.
 * - `queryFn` and `setQueryData` fence results by epoch so a slower, older response cannot
 *   overwrite newer cached data.
 */
export class SinvalQueryBridge {
  private readonly guard: EpochGuard;
  private readonly invalidator: SinvalInvalidator;
  private readonly matches: (hint: SinvalWireHint, query: Query) => boolean;
  private readonly unsubscribeCache: () => void;

  constructor(
    readonly queryClient: QueryClient,
    private readonly options: SinvalQueryBridgeOptions,
  ) {
    const timing = options.timing ?? defaultTiming;
    this.guard = new EpochGuard({ timing });
    this.matches = options.matches ?? defaultMatches;
    this.invalidator = new SinvalInvalidator({
      source: options.source,
      timing,
      ...(options.coalesceMs !== undefined ? { coalesceMs: options.coalesceMs } : {}),
      ...(options.jitterMs !== undefined ? { jitterMs: options.jitterMs } : {}),
      onInvalidate: (batch) => {
        this.invalidate(batch);
      },
      onRevoked: (scopes) => {
        this.revoke(scopes);
      },
      ...(options.catchUpOnFreshConnect === false
        ? {}
        : {
            onFreshConnect: (connect: SinvalFreshConnect) => {
              this.catchUp(connect);
            },
          }),
    });
    this.unsubscribeCache = queryClient.getQueryCache().subscribe((event) => {
      if (event.type === 'removed') {
        this.guard.forget(event.query.queryHash);
      }
    });
  }

  /** Epochs of the data cached per query hash. */
  get fence(): EpochFence {
    return this.guard.fence;
  }

  /** Raw hints as they arrive, before coalescing (the cutover uses this). */
  onHint(listener: (hint: SinvalWireHint) => void): () => void {
    return this.invalidator.onHint(listener);
  }

  /**
   * Wrap a fetcher that returns `{ data, epoch }` into a fenced `queryFn`. If the response is
   * older than what the cache holds, the cached data is kept; if it is concurrent with it, the
   * cached data is kept and the query refetched.
   */
  queryFn<T, TKey extends QueryKey = QueryKey>(
    fetcher: (context: QueryFunctionContext<TKey>) => Promise<EpochResult<T>>,
  ): QueryFunction<T, TKey> {
    return async (context) => {
      const result = await fetcher(context);
      const current = this.queryClient.getQueryData<T>(context.queryKey);
      const decision = this.decide(context.queryKey, result.epoch, current !== undefined);
      return decision === 'accept' ? result.data : (current as T);
    };
  }

  /**
   * `setQueryData` for a mutation response (or any data with an epoch). Returns true if applied.
   * A response older than the cached data is dropped; a concurrent one triggers a refetch.
   */
  setQueryData(queryKey: QueryKey, data: unknown, epoch: string | null | undefined): boolean {
    const hasData = this.queryClient.getQueryData(queryKey) !== undefined;
    if (this.decide(queryKey, epoch, hasData) !== 'accept') {
      return false;
    }
    this.queryClient.setQueryData(queryKey, data);
    return true;
  }

  /** Flush pending invalidations now. */
  flush(): void {
    this.invalidator.flush();
  }

  dispose(): void {
    this.invalidator.dispose();
    this.unsubscribeCache();
  }

  // ---------------------------------------------------------------------------------------------

  private decide(queryKey: QueryKey, epoch: string | null | undefined, hasData: boolean) {
    const hash =
      this.queryClient.getQueryCache().find({ queryKey, exact: true })?.queryHash ??
      hashKey(queryKey);
    return this.guard.decide(hash, epoch, hasData, () => {
      void this.queryClient.invalidateQueries({ queryKey, exact: true });
    });
  }

  private invalidate(batch: SinvalInvalidationBatch): void {
    void this.queryClient.invalidateQueries({
      predicate: (query) =>
        batch.hints.some((h) => this.matches(h, query)) || batch.resyncs(depsOf(query)),
    });
  }

  private revoke(scopes: readonly string[]): void {
    const revoked = new Set(scopes);
    const predicate = (query: Query): boolean =>
      depsOf(query)?.scopes.some((s) => revoked.has(s)) ?? false;
    const policy = this.options.onRevoked ?? 'reset';
    if (typeof policy === 'function') {
      policy(scopes);
    } else if (policy === 'remove') {
      this.queryClient.removeQueries({ predicate });
    } else {
      void this.queryClient.resetQueries({ predicate });
    }
  }

  private catchUp(connect: SinvalFreshConnect): void {
    void this.queryClient.invalidateQueries({
      predicate: (query) =>
        depsOf(query) !== undefined && connect.isBehind(this.guard.get(query.queryHash)),
    });
  }
}
