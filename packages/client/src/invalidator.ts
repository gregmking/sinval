import {
  compareSnapshots,
  decodeCursor,
  type PgSnapshot,
  type SinvalWireHint,
} from '@sinvaljs/core';
import { InvalidationCoalescer } from './coalescer.js';
import { EpochFence, parseEpoch, type FenceDecision } from './epoch-fence.js';
import type { SinvalOpenEvent, SinvalSourceListeners } from './event-source.js';
import { defaultTiming, type SinvalTiming } from './timing.js';

/**
 * What a cached entry (a query, an SWR key, an RTK Query tag) depends on. A hint invalidates the
 * entry when its scope matches and, if the entry names an entity or event types, those match too.
 */
export interface SinvalDeps {
  readonly scopes: readonly string[];
  /** Only hints for this entity (or hints without an entity) invalidate the entry. */
  readonly entityId?: string;
  /** Only these event types invalidate the entry. */
  readonly events?: readonly string[];
}

/** Whether `hint` invalidates an entry that depends on `deps`. */
export function matchesDeps(hint: SinvalWireHint, deps: SinvalDeps | undefined): boolean {
  if (!deps?.scopes.includes(hint.scopeKey)) {
    return false;
  }
  if (deps.events !== undefined && !deps.events.includes(hint.eventType)) {
    return false;
  }
  return deps.entityId === undefined || hint.entityId === null || hint.entityId === deps.entityId;
}

/** The subset of `SinvalEventSource` an invalidator needs (so tests and other transports can plug in). */
export interface SinvalSignalSource {
  on<K extends keyof SinvalSourceListeners>(
    event: K,
    listener: SinvalSourceListeners[K],
  ): () => void;
}

/** One coalesced flush: the distinct hints that arrived, and the scopes that need a full resync. */
export class SinvalInvalidationBatch {
  constructor(
    readonly hints: readonly SinvalWireHint[],
    /** Scopes the server could not replay exactly (`resync_required`): refetch everything in them. */
    readonly resyncScopes: ReadonlySet<string>,
  ) {}

  /** Whether an entry with these deps must refetch. */
  affects(deps: SinvalDeps | undefined): boolean {
    return this.hints.some((hint) => matchesDeps(hint, deps)) || this.resyncs(deps);
  }

  /** Whether an entry with these deps is in a scope that needs a full resync. */
  resyncs(deps: SinvalDeps | undefined): boolean {
    return (
      this.resyncScopes.size > 0 && (deps?.scopes.some((s) => this.resyncScopes.has(s)) ?? false)
    );
  }
}

/**
 * A connection that started without a cursor (first load, or a cursor the server refused). Data
 * fetched before it may predate writes that no hint will ever report, so entries whose data is
 * not known to be at least as new as `start` should refetch.
 */
export interface SinvalFreshConnect {
  /** The connection's starting snapshot, if the server sent an exact one. */
  readonly start: PgSnapshot | null;
  /** Whether data read at `epoch` (undefined: unknown) may be older than the connection's start. */
  isBehind(epoch: PgSnapshot | undefined): boolean;
}

export interface SinvalInvalidatorOptions {
  readonly source: SinvalSignalSource;
  /** Called once per coalesced flush with everything that arrived in the window. */
  readonly onInvalidate: (batch: SinvalInvalidationBatch) => void;
  /** Called when the server revokes scopes: drop or reset everything cached for them. */
  readonly onRevoked?: (scopes: readonly string[]) => void;
  /** Called when a connection starts without a cursor. Omit to skip the catch-up. */
  readonly onFreshConnect?: (connect: SinvalFreshConnect) => void;
  /** Coalescing window for invalidations. Default 150 ms. */
  readonly coalesceMs?: number;
  /** Random extra delay per flush, per client, to spread refetches. Default 300 ms. */
  readonly jitterMs?: number;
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

/**
 * The cache-independent half of every sinval cache adapter (ADR-005): turns a stream of hints into
 * coalesced, jittered, deduplicated batches. An adapter only translates a batch into its cache's
 * own "refetch these" call (`invalidateQueries`, `invalidateTags`, `mutate`).
 */
export class SinvalInvalidator {
  private readonly coalescer: InvalidationCoalescer<Work>;
  private readonly hintListeners = new Set<(hint: SinvalWireHint) => void>();
  private readonly unsubscribers: (() => void)[] = [];

  constructor(private readonly options: SinvalInvalidatorOptions) {
    this.coalescer = new InvalidationCoalescer<Work>({
      windowMs: options.coalesceMs ?? 150,
      jitterMs: options.jitterMs ?? 300,
      key: workKey,
      timing: options.timing ?? defaultTiming,
      flush: (items) => {
        options.onInvalidate(
          new SinvalInvalidationBatch(
            items.flatMap((w) => (w.kind === 'hint' ? [w.hint] : [])),
            new Set(items.flatMap((w) => (w.kind === 'scope' ? [w.scopeKey] : []))),
          ),
        );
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
        options.onRevoked?.(scopes);
      }),
      source.on('open', (event) => {
        this.onOpen(event);
      }),
    );
  }

  /** Raw hints as they arrive, before coalescing (a stream-to-database cutover uses this). */
  onHint(listener: (hint: SinvalWireHint) => void): () => void {
    this.hintListeners.add(listener);
    return () => {
      this.hintListeners.delete(listener);
    };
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

  private onOpen(event: SinvalOpenEvent): void {
    const { onFreshConnect } = this.options;
    if (event.resumed || onFreshConnect === undefined) {
      return;
    }
    let start: PgSnapshot | null = null;
    try {
      const cursor = event.cursor === null ? null : decodeCursor(event.cursor);
      start = cursor?.kind === 'v1' ? cursor.snapshot : null;
    } catch {
      start = null;
    }
    onFreshConnect({
      start,
      isBehind: (epoch) => {
        if (epoch === undefined || start === null) {
          return true;
        }
        const order = compareSnapshots(epoch, start);
        return order !== 'equal' && order !== 'newer';
      },
    });
  }
}

/** Consecutive `concurrent` results tolerated for one key before accepting anyway. */
const MAX_CONCURRENT_REFETCHES = 3;

export interface EpochGuardOptions {
  readonly timing?: SinvalTiming;
  /** Consecutive `concurrent` results for one key before accepting anyway. Default 3. */
  readonly maxConcurrentRefetches?: number;
}

/**
 * Epoch fencing for any cache (ADR-005): decides whether a response may replace what is cached,
 * and asks for a refetch when the two are concurrent. Adapters call `decide` from their fetcher
 * and from mutation handlers that write responses into the cache.
 */
export class EpochGuard<K = string> {
  readonly fence = new EpochFence<K>();
  private readonly timing: SinvalTiming;
  private readonly maxConcurrent: number;
  private readonly concurrentStreak = new Map<K, number>();

  constructor(options: EpochGuardOptions = {}) {
    this.timing = options.timing ?? defaultTiming;
    this.maxConcurrent = options.maxConcurrentRefetches ?? MAX_CONCURRENT_REFETCHES;
  }

  /**
   * Whether data read at `rawEpoch` (an `X-Sinval-Epoch` value) may replace what `key` holds.
   * - `accept`: use the new data; its epoch is recorded.
   * - `stale`: keep the cached data, which is strictly newer.
   * - `concurrent`: keep the cached data; `refetch` is called on the next tick, since a read that
   *   starts now sees both writes. After `maxConcurrentRefetches` in a row (a misbehaving backend,
   *   such as a lagging replica) the data is accepted instead.
   *
   * With nothing cached (`hasData` false) there is nothing to protect, so the data is accepted.
   */
  decide(
    key: K,
    rawEpoch: string | null | undefined,
    hasData: boolean,
    refetch: () => void,
  ): FenceDecision {
    const epoch = parseEpoch(rawEpoch);
    let decision = this.fence.decide(key, epoch);
    if (decision !== 'accept' && !hasData) {
      decision = 'accept';
    }
    if (decision === 'concurrent') {
      const streak = (this.concurrentStreak.get(key) ?? 0) + 1;
      if (streak > this.maxConcurrent) {
        decision = 'accept';
      } else {
        this.concurrentStreak.set(key, streak);
        this.timing.setTimeout(refetch, 0);
      }
    }
    if (decision === 'accept') {
      this.concurrentStreak.delete(key);
      this.fence.record(key, epoch);
    }
    return decision;
  }

  /** The epoch of the data cached under `key`, if fenced. */
  get(key: K): PgSnapshot | undefined {
    return this.fence.get(key);
  }

  /** Forget `key` (its cache entry was removed). */
  forget(key: K): void {
    this.fence.delete(key);
    this.concurrentStreak.delete(key);
  }
}
