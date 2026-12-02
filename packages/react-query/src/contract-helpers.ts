import {
  type EventDefinition,
  type ScopeInput,
  type ScopeSchema,
  type SinvalContract,
} from '@sinval/core';
import { sinvalMeta, type SinvalQueryDeps } from './bridge.js';
import { type CutoverOptions } from './cutover.js';

export type ContractScopeTuple<TScopes extends Record<string, ScopeSchema>> = {
  [K in Extract<keyof TScopes, string>]: readonly [scope: K, params: ScopeInput<TScopes[K]>];
}[Extract<keyof TScopes, string>];

export interface TypedSinvalMetaInput<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<Extract<keyof TScopes, string>>>,
> {
  /** One scope tuple (`['workspace', { workspaceId }]`) or several (`scopes`). */
  readonly scope?: ContractScopeTuple<TScopes>;
  readonly scopes?: readonly ContractScopeTuple<TScopes>[];
  readonly entityId?: string;
  readonly events?: readonly Extract<keyof TEvents, string>[];
}

export interface TypedCutoverInput<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<Extract<keyof TScopes, string>>>,
> extends Omit<CutoverOptions, 'events' | 'scopeKey'> {
  readonly scope?: ContractScopeTuple<TScopes>;
  readonly events: readonly Extract<keyof TEvents, string>[];
}

export interface SinvalContractHelpers<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<Extract<keyof TScopes, string>>>,
> {
  /** Validate and encode a single scope key against the shared contract. */
  scope<K extends Extract<keyof TScopes, string>>(
    scopeName: K,
    params: ScopeInput<TScopes[K]>,
  ): string;
  /** Build compile-time checked `meta` for TanStack Query's `useQuery`. */
  meta(input: TypedSinvalMetaInput<TScopes, TEvents>): { sinval: SinvalQueryDeps };
  /** Build compile-time checked options for `SinvalCutover` / `useSinvalCutover`. */
  cutover(input: TypedCutoverInput<TScopes, TEvents>): CutoverOptions;
}

/**
 * Bind a shared `defineSinvalContract(...)` to TanStack Query helpers so scope names, scope
 * parameters, and event names are checked at compile time across both backend `emitHint` and
 * frontend `meta` / `useSinvalCutover` calls.
 */
export function createContractHelpers<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<Extract<keyof TScopes, string>>>,
>(contract: SinvalContract<TScopes, TEvents>): SinvalContractHelpers<TScopes, TEvents> {
  const encodeTuple = (tuple: ContractScopeTuple<TScopes>): string =>
    contract.encodeScope(tuple[0], tuple[1]);

  return {
    scope(scopeName, params) {
      return contract.encodeScope(scopeName, params);
    },

    meta(input) {
      const encoded: string[] = [];
      if (input.scope !== undefined) {
        encoded.push(encodeTuple(input.scope));
      }
      if (input.scopes !== undefined) {
        for (const tuple of input.scopes) {
          encoded.push(encodeTuple(tuple));
        }
      }
      if (encoded.length === 0) {
        throw new Error('sinval.meta() requires `scope` or a non-empty `scopes` array.');
      }
      if (input.events !== undefined) {
        for (const eventName of input.events) {
          if (!(eventName in contract.events)) {
            throw new Error(`Unknown contract event "${eventName}".`);
          }
        }
      }
      return sinvalMeta({
        scopes: encoded,
        ...(input.entityId !== undefined ? { entityId: input.entityId } : {}),
        ...(input.events !== undefined ? { events: input.events } : {}),
      });
    },

    cutover(input) {
      for (const eventName of input.events) {
        if (!(eventName in contract.events)) {
          throw new Error(`Unknown contract event "${eventName}".`);
        }
      }
      const { scope, ...rest } = input;
      return {
        ...rest,
        ...(scope !== undefined ? { scopeKey: encodeTuple(scope) } : {}),
      };
    },
  };
}
