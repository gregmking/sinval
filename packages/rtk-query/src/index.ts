import { SinvalInvalidator, type SinvalSignalSource, type SinvalTiming } from '@sinvaljs/client';
import type { EventDefinition, ScopeInput, ScopeSchema, SinvalContract } from '@sinvaljs/core';

/** The RTK Query tag type sinval uses. Add it to your API's `tagTypes`. */
export const SINVAL_TAG_TYPE = 'Sinval';

/** An RTK Query tag for one sinval scope: `{ type: 'Sinval', id: scopeKey }`. */
export interface SinvalTag {
  readonly type: typeof SINVAL_TAG_TYPE;
  readonly id: string;
}

/** The tag for a scope key, for `providesTags`. */
export function sinvalTag(scopeKey: string): SinvalTag {
  return { type: SINVAL_TAG_TYPE, id: scopeKey };
}

type ScopeNameOf<TScopes extends Record<string, ScopeSchema>> = Extract<keyof TScopes, string>;

export interface SinvalTagHelpers<TScopes extends Record<string, ScopeSchema>> {
  /** The tag for a contract scope, with its params checked by the contract's schema. */
  tag<K extends ScopeNameOf<TScopes>>(scope: K, params: ScopeInput<TScopes[K]>): SinvalTag;
}

/**
 * Typed tags from a contract:
 *
 * ```ts
 * const sinval = createSinvalTags(contract);
 * providesTags: (result, error, { projectId }) => [sinval.tag('project', { projectId })],
 * ```
 */
export function createSinvalTags<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<ScopeNameOf<TScopes>>>,
>(contract: SinvalContract<TScopes, TEvents>): SinvalTagHelpers<TScopes> {
  return {
    tag: (scope, params) => sinvalTag(contract.encodeScope(scope, params)),
  };
}

/**
 * The parts of an RTK Query API the adapter uses: `api.util.invalidateTags`. Typed loosely so
 * any API whose `tagTypes` include `'Sinval'` fits.
 */
export interface SinvalRtkApi {
  readonly util: {
    invalidateTags(tags: (SinvalTag | typeof SINVAL_TAG_TYPE)[]): unknown;
  };
}

export interface ConnectSinvalOptions {
  /** The API created with `createApi`, with `'Sinval'` in its `tagTypes`. */
  readonly api: SinvalRtkApi;
  /** The store's `dispatch`. */
  readonly dispatch: (action: never) => unknown;
  /** Usually a `SinvalEventSource`. */
  readonly source: SinvalSignalSource;
  /**
   * Called when the server revokes scopes. Their tags are invalidated, so the queries refetch
   * and fail; RTK Query keeps the last `data` after an error, so read `currentData`, or reset the
   * API state here, to stop showing it.
   */
  readonly onRevoked?: (scopes: readonly string[]) => void;
  /**
   * Refetch every sinval-tagged query when a connection starts without a cursor (first load, or
   * after a cursor the server refused), since data fetched before it may miss writes no hint will
   * report. Default true.
   */
  readonly refetchOnFreshConnect?: boolean;
  /** Coalescing window for invalidations. Default 150 ms. */
  readonly coalesceMs?: number;
  /** Random extra delay per flush, per client, to spread refetches. Default 300 ms. */
  readonly jitterMs?: number;
  readonly timing?: SinvalTiming;
}

export interface SinvalRtkConnection {
  /** Dispatch pending invalidations now. */
  flush(): void;
  /** Stop listening. */
  dispose(): void;
}

/**
 * Connect a hint stream to an RTK Query API (ADR-005): hints are coalesced and jittered, then
 * each flush dispatches one `invalidateTags` with the tags of the scopes that changed.
 *
 * Matching is by scope: a query that provides `sinvalTag(scopeKey)` refetches on any hint in
 * that scope. Entity and event filters (as in `SinvalDeps`) have no RTK Query equivalent; use a
 * narrower scope where that matters. Responses are not epoch-fenced.
 */
export function connectSinval(options: ConnectSinvalOptions): SinvalRtkConnection {
  const { api, source } = options;
  const dispatch = options.dispatch as (action: unknown) => unknown;
  const invalidate = (scopes: Iterable<string>) => {
    const tags = [...new Set(scopes)].map(sinvalTag);
    if (tags.length > 0) {
      dispatch(api.util.invalidateTags(tags));
    }
  };
  const invalidator = new SinvalInvalidator({
    source,
    ...timingOptions(options),
    onInvalidate: (batch) => {
      invalidate([...batch.hints.map((hint) => hint.scopeKey), ...batch.resyncScopes]);
    },
    onRevoked: (scopes) => {
      invalidate(scopes);
      options.onRevoked?.(scopes);
    },
    ...(options.refetchOnFreshConnect === false
      ? {}
      : {
          onFreshConnect: () => {
            // The bare tag type invalidates every id of that type.
            dispatch(api.util.invalidateTags([SINVAL_TAG_TYPE]));
          },
        }),
  });
  return {
    flush: () => {
      invalidator.flush();
    },
    dispose: () => {
      invalidator.dispose();
    },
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
