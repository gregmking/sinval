import {
  EpochFence,
  InvalidationCoalescer,
  defaultTiming,
  parseEpoch,
  type FenceDecision,
  type SinvalOpenEvent,
  type SinvalSourceListeners,
  type SinvalTiming,
} from '@sinvaljs/client';
import { compareSnapshots, decodeCursor, type SinvalWireHint } from '@sinvaljs/core';
import {
  hashKey,
  type Query,
  type QueryClient,
  type QueryFunction,
  type QueryFunctionContext,
  type QueryKey,
} from '@tanstack/react-query';

/**
 * What a query depends on, stored in its `meta.sinval`. A hint invalidates the query when its
 * scope matches and, if the query names an entity or event types, those match too.
 */
export interface SinvalQueryDeps {
  readonly scopes: readonly string[];
  /** Only hints for this entity (or hints without an entity) invalidate the query. */
  readonly entityId?: string;
  /** Only these event types invalidate the query. */
  readonly events?: readonly string[];
}

/** `meta` for `useQuery`: `useQuery({ queryKey, queryFn, meta: sinvalMeta({ scopes: [key] }) })`. */
export function sinvalMeta(deps: SinvalQueryDeps): { sinval: SinvalQueryDeps } {
  return { sinval: deps };
}

/** The subset of `SinvalEventSource` the bridge needs (so tests and other transports can plug in). */
export interface SinvalSignalSource {
  on<K extends keyof SinvalSourceListeners>(
    event: K,
    listener: SinvalSourceListeners[K],
  ): () => void;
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

type Work =
  | { readonly kind: 'hint'; readonly hint: SinvalWireHint }
  | { readonly kind: 'scope'; readonly scopeKey: string };

function workKey(w: Work): string {
  return w.kind === 'scope'
    ? `s\u0000${w.scopeKey}`
    : `h\u0000${w.hint.scopeKey}\u0000${w.hint.eventType}\u0000${w.hint.entityId ?? ''}`;
}

export function depsOf(query: Query): SinvalQueryDeps | undefined {
  const deps = query.meta?.sinval as SinvalQueryDeps | undefined;
  return deps !== undefined && Array.isArray(deps.scopes) ? deps : undefined;
}

export function defaultMatches(hint: SinvalWireHint, query: Query): boolean {
  const deps = depsOf(query);
  if (!deps?.scopes.includes(hint.scopeKey)) {
    return false;
  }
  if (deps.events !== undefined && !deps.events.includes(hint.eventType)) {
    return false;
  }
  return deps.entityId === undefined || hint.entityId === null || hint.entityId === deps.entityId;
}

/** Consecutive `concurrent` results tolerated for one query before accepting anyway. */
const MAX_CONCURRENT_REFETCHES = 3;

/**
 * Connects a sinval event source to a TanStack `QueryClient` (ADR-005).
 *
 * - Hints are coalesced per window, jittered per client, and turned into one
 *   `invalidateQueries` call per flush; each affected active query refetches once.
 * - `resync` invalidates every query of the listed scopes; `revoked` resets (or removes) them.
 * - `queryFn` and `setQueryData` fence results by epoch so a slower, older response cannot
 *   overwrite newer cached data.
 */
export class SinvalQueryBridge {
  readonly fence = new EpochFence();
  private readonly coalescer: InvalidationCoalescer<Work>;
  private readonly matches: (hint: SinvalWireHint, query: Query) => boolean;
  private readonly timing: SinvalTiming;
  private readonly hintListeners = new Set<(hint: SinvalWireHint) => void>();
  private readonly concurrentStreak = new Map<string, number>();
  private readonly unsubscribers: (() => void)[] = [];

  constructor(
    readonly queryClient: QueryClient,
    private readonly options: SinvalQueryBridgeOptions,
  ) {
    this.timing = options.timing ?? defaultTiming;
    this.matches = options.matches ?? defaultMatches;
    this.coalescer = new InvalidationCoalescer<Work>({
      windowMs: options.coalesceMs ?? 150,
      jitterMs: options.jitterMs ?? 300,
      key: workKey,
      timing: this.timing,
      flush: (items) => {
        this.invalidate(items);
      },
    });
    const { source } = options;
    this.unsubscribers.push(
      source.on('hint', (hint) => {
        for (const listener of [...this.hintListeners]) {
          listener(hint);
        }
        this.coalescer.add({ kind: 'hint', hint });
      }),
      source.on('resync', ({ scopes }) => {
        for (const scopeKey of scopes) {
          this.coalescer.add({ kind: 'scope', scopeKey });
        }
      }),
      source.on('revoked', (scopes) => {
        this.revoke(scopes);
      }),
      source.on('open', (event) => {
        this.onOpen(event);
      }),
      queryClient.getQueryCache().subscribe((event) => {
        if (event.type === 'removed') {
          this.fence.delete(event.query.queryHash);
          this.concurrentStreak.delete(event.query.queryHash);
        }
      }),
    );
  }

  /** Raw hints as they arrive, before coalescing (the cutover uses this). */
  onHint(listener: (hint: SinvalWireHint) => void): () => void {
    this.hintListeners.add(listener);
    return () => {
      this.hintListeners.delete(listener);
    };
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
      const hash = this.hashOf(context.queryKey);
      const current = this.queryClient.getQueryData<T>(context.queryKey);
      const decision = this.decide(hash, context.queryKey, result.epoch, current !== undefined);
      return decision === 'accept' ? result.data : (current as T);
    };
  }

  /**
   * `setQueryData` for a mutation response (or any data with an epoch). Returns true if applied.
   * A response older than the cached data is dropped; a concurrent one triggers a refetch.
   */
  setQueryData(queryKey: QueryKey, data: unknown, epoch: string | null | undefined): boolean {
    const hash = this.hashOf(queryKey);
    const hasData = this.queryClient.getQueryData(queryKey) !== undefined;
    if (this.decide(hash, queryKey, epoch, hasData) !== 'accept') {
      return false;
    }
    this.queryClient.setQueryData(queryKey, data);
    return true;
  }

  /** Flush pending invalidations now. */
  flush(): void {
    this.coalescer.flushNow();
  }

  dispose(): void {
    this.coalescer.dispose();
    for (const unsubscribe of this.unsubscribers.splice(0)) {
      unsubscribe();
    }
    this.hintListeners.clear();
  }

  // ---------------------------------------------------------------------------------------------

  private hashOf(queryKey: QueryKey): string {
    return (
      this.queryClient.getQueryCache().find({ queryKey, exact: true })?.queryHash ??
      hashKey(queryKey)
    );
  }

  private decide(
    hash: string,
    queryKey: QueryKey,
    rawEpoch: string | null | undefined,
    hasData: boolean,
  ): FenceDecision {
    const epoch = parseEpoch(rawEpoch);
    let decision = this.fence.decide(hash, epoch);
    if (decision !== 'accept' && !hasData) {
      decision = 'accept'; // Nothing cached to protect.
    }
    if (decision === 'concurrent') {
      const streak = (this.concurrentStreak.get(hash) ?? 0) + 1;
      if (streak > MAX_CONCURRENT_REFETCHES) {
        decision = 'accept'; // A misbehaving (e.g. lagging-replica) backend: stop refetching.
      } else {
        this.concurrentStreak.set(hash, streak);
        this.timing.setTimeout(() => {
          void this.queryClient.invalidateQueries({ queryKey, exact: true });
        }, 0);
      }
    }
    if (decision === 'accept') {
      this.concurrentStreak.delete(hash);
      this.fence.record(hash, epoch);
    }
    return decision;
  }

  private invalidate(items: readonly Work[]): void {
    const hints = items.flatMap((w) => (w.kind === 'hint' ? [w.hint] : []));
    const scopes = new Set(items.flatMap((w) => (w.kind === 'scope' ? [w.scopeKey] : [])));
    void this.queryClient.invalidateQueries({
      predicate: (query) =>
        hints.some((h) => this.matches(h, query)) ||
        (scopes.size > 0 && (depsOf(query)?.scopes.some((s) => scopes.has(s)) ?? false)),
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

  private onOpen(event: SinvalOpenEvent): void {
    if (event.resumed || this.options.catchUpOnFreshConnect === false) {
      return;
    }
    let start: ReturnType<typeof decodeCursor> | null = null;
    try {
      start = event.cursor === null ? null : decodeCursor(event.cursor);
    } catch {
      start = null;
    }
    void this.queryClient.invalidateQueries({
      predicate: (query) => {
        if (depsOf(query) === undefined) {
          return false;
        }
        const epoch = this.fence.get(query.queryHash);
        if (epoch === undefined || start?.kind !== 'v1') {
          return true;
        }
        const order = compareSnapshots(epoch, start.snapshot);
        return order !== 'equal' && order !== 'newer';
      },
    });
  }
}
