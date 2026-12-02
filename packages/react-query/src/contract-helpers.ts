import {
  type EventDefinition,
  type ScopeInput,
  type ScopeSchema,
  type SinvalContract,
} from '@sinval/core';
import { sinvalMeta, type SinvalQueryDeps } from './bridge.js';
import { type CutoverOptions } from './cutover.js';

type ScopeNameOf<TScopes extends Record<string, ScopeSchema>> = Extract<keyof TScopes, string>;

/**
 * `[scopeName, params]` for one of the scope names `K`, with the params that scope's schema
 * expects. Distributes over `K`, so a tuple can't pair one scope's name with another's params.
 */
export type ContractScopeTuple<
  TScopes extends Record<string, ScopeSchema>,
  K extends ScopeNameOf<TScopes> = ScopeNameOf<TScopes>,
> = {
  [S in K]: readonly [scope: S, params: ScopeInput<TScopes[S]>];
}[K];

/**
 * The events whose contract scope is one of `K`. A hint reaches a query only through one of the
 * query's scope keys, and each event is emitted in exactly one scope, so an event outside `K`
 * could never invalidate the query.
 */
export type ContractEventIn<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<ScopeNameOf<TScopes>>>,
  K extends ScopeNameOf<TScopes>,
> = {
  [E in Extract<keyof TEvents, string>]: TEvents[E]['scope'] extends K ? E : never;
}[Extract<keyof TEvents, string>];

/** The scope names used by the tuple type `T`. */
type TupleScopeName<
  TScopes extends Record<string, ScopeSchema>,
  T extends ContractScopeTuple<TScopes>,
> = Extract<T[0], ScopeNameOf<TScopes>>;

// The helpers infer `T`, the exact tuple type(s) passed as `scope`/`scopes`, and derive the
// allowed events from `T[0]`. (Inferring the scope names directly through `ContractScopeTuple`
// does not work: TypeScript falls back to every scope name, and the event check never narrows.)

export interface TypedSinvalMetaInput<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<ScopeNameOf<TScopes>>>,
  T extends ContractScopeTuple<TScopes> = ContractScopeTuple<TScopes>,
> {
  /** One scope tuple (`['workspace', { workspaceId }]`) or several (`scopes`). */
  readonly scope?: T;
  readonly scopes?: readonly T[];
  readonly entityId?: string;
  /** Only these events invalidate the query. Each must belong to one of the query's scopes. */
  readonly events?: readonly NoInfer<
    ContractEventIn<TScopes, TEvents, TupleScopeName<TScopes, T>>
  >[];
}

export interface TypedCutoverInput<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<ScopeNameOf<TScopes>>>,
  T extends ContractScopeTuple<TScopes> = ContractScopeTuple<TScopes>,
> extends Omit<CutoverOptions, 'events' | 'scopeKey'> {
  /** Restrict to hints from this scope. The `events` must then belong to it. */
  readonly scope?: T;
  readonly events: readonly NoInfer<
    ContractEventIn<TScopes, TEvents, TupleScopeName<TScopes, T>>
  >[];
}

export interface SinvalContractHelpers<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<ScopeNameOf<TScopes>>>,
> {
  /** Validate and encode a single scope key against the shared contract. */
  scope<K extends ScopeNameOf<TScopes>>(scopeName: K, params: ScopeInput<TScopes[K]>): string;
  /**
   * Build `meta` for TanStack Query's `useQuery`, checked against the contract: scope names and
   * params, event names, and that each event belongs to one of the query's scopes.
   */
  meta<const T extends ContractScopeTuple<TScopes>>(
    input: TypedSinvalMetaInput<TScopes, TEvents, T>,
  ): { sinval: SinvalQueryDeps };
  /** Build checked options for `SinvalCutover` / `useSinvalCutover`. */
  cutover<const T extends ContractScopeTuple<TScopes> = ContractScopeTuple<TScopes>>(
    input: TypedCutoverInput<TScopes, TEvents, T>,
  ): CutoverOptions;
}

/**
 * Bind a shared `defineSinvalContract(...)` to TanStack Query helpers so scope names, scope
 * parameters, and event names are checked at compile time across both backend `emitHint` and
 * frontend `meta` / `useSinvalCutover` calls. The same checks run at runtime, for callers that
 * bypass the types.
 */
export function createContractHelpers<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<ScopeNameOf<TScopes>>>,
>(contract: SinvalContract<TScopes, TEvents>): SinvalContractHelpers<TScopes, TEvents> {
  const encodeTuple = (tuple: ContractScopeTuple<TScopes>): string =>
    contract.encodeScope(tuple[0], tuple[1]);

  /** Throw unless every event is the contract's own and belongs to one of `scopeNames`. */
  const checkEvents = (events: readonly string[], scopeNames: ReadonlySet<string> | null): void => {
    for (const eventName of events) {
      if (!Object.hasOwn(contract.events, eventName)) {
        throw new Error(`Unknown contract event "${eventName}".`);
      }
      const eventScope = (contract.events as Record<string, EventDefinition<string>>)[eventName]!
        .scope;
      if (scopeNames !== null && !scopeNames.has(eventScope)) {
        throw new Error(
          `Event "${eventName}" is emitted in scope "${eventScope}", which this query does not ` +
            `subscribe to (${[...scopeNames].join(', ')}), so it could never invalidate it.`,
        );
      }
    }
  };

  return {
    scope(scopeName, params) {
      return contract.encodeScope(scopeName, params);
    },

    meta(input) {
      const tuples: ContractScopeTuple<TScopes>[] = [];
      if (input.scope !== undefined) {
        tuples.push(input.scope);
      }
      if (input.scopes !== undefined) {
        tuples.push(...input.scopes);
      }
      if (tuples.length === 0) {
        throw new Error('sinval.meta() requires `scope` or a non-empty `scopes` array.');
      }
      if (input.events !== undefined) {
        checkEvents(input.events, new Set(tuples.map((t) => t[0])));
      }
      return sinvalMeta({
        scopes: tuples.map(encodeTuple),
        ...(input.entityId !== undefined ? { entityId: input.entityId } : {}),
        ...(input.events !== undefined ? { events: input.events } : {}),
      });
    },

    cutover(input) {
      const { scope, ...rest } = input;
      checkEvents(input.events, scope !== undefined ? new Set([scope[0]]) : null);
      return {
        ...rest,
        ...(scope !== undefined ? { scopeKey: encodeTuple(scope) } : {}),
      };
    },
  };
}
