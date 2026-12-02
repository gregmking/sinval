import { type z } from 'zod';

export const SINVAL_REVOKE_EVENT = 'sinval.revoked' as const;
export const SINVAL_RESYNC_EVENT = 'sinval.resync_required' as const;

export type ScopeParamValue = string | number | boolean;
export type ScopeSchema = z.ZodObject<Record<string, z.ZodType<ScopeParamValue>>>;

export interface EventDefinition<ScopeName extends string> {
  readonly scope: ScopeName;
  /**
   * Whether this invalidation hint carries an optional opaque entity ID (e.g. UUID).
   * Mutable row fields are intentionally excluded from the contract (ADR-001).
   */
  readonly hasEntityId?: boolean;
}

export interface SinvalContractInput<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<Extract<keyof TScopes, string>>>,
> {
  readonly scopes: TScopes;
  readonly events: TEvents;
}

export type ScopeInputForEvent<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<Extract<keyof TScopes, string>>>,
  E extends Extract<keyof TEvents, string>,
> = z.input<TScopes[TEvents[E]['scope']]>;

export interface SinvalContract<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<Extract<keyof TScopes, string>>>,
> {
  readonly scopes: TScopes;
  readonly events: TEvents;
  encodeScope<K extends Extract<keyof TScopes, string>>(
    scopeName: K,
    params: z.input<TScopes[K]>,
  ): string;
  validateEmit<E extends Extract<keyof TEvents, string>>(
    eventType: E,
    input: {
      readonly scope: ScopeInputForEvent<TScopes, TEvents, E>;
      readonly entityId?: string | null;
    },
  ): {
    readonly scopeName: TEvents[E]['scope'];
    readonly scopeKey: string;
    readonly eventType: E;
    readonly entityId: string | null;
  };
}

const SCOPE_NAME_RE = /^[a-z][a-zA-Z0-9_-]{0,63}$/;
const EVENT_NAME_RE = /^[a-z][a-zA-Z0-9._-]{0,127}$/;
const OPAQUE_ID_MAX_LEN = 128;

export class SinvalContractError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'SinvalContractError';
  }
}

/**
 * Deterministic, injection-safe canonical encoding for a scope key:
 * `<scopeName>:<sortedKey1>=<urlEncodedVal1>&<sortedKey2>=<urlEncodedVal2>`.
 */
export function encodeScopeKey(
  scopeName: string,
  params: Readonly<Record<string, ScopeParamValue>>,
): string {
  if (!SCOPE_NAME_RE.test(scopeName)) {
    throw new SinvalContractError(`Invalid scope name: "${scopeName}"`);
  }
  const keys = Object.keys(params).sort();
  if (keys.length === 0) {
    return scopeName;
  }
  const pairs = keys.map((key) => {
    const value = params[key];
    return `${encodeURIComponent(key)}=${encodeURIComponent(String(value))}`;
  });
  return `${scopeName}:${pairs.join('&')}`;
}

function validateEntityId(entityId: string | null | undefined, allowed: boolean): string | null {
  if (entityId === undefined || entityId === null) {
    return null;
  }
  if (!allowed) {
    throw new SinvalContractError(
      'Event does not declare `hasEntityId: true`; omit `entityId` or enable it on the contract.',
    );
  }
  if (entityId.length === 0 || entityId.length > OPAQUE_ID_MAX_LEN) {
    throw new SinvalContractError(
      `entityId must be between 1 and ${OPAQUE_ID_MAX_LEN} characters.`,
    );
  }
  if (/[\r\n]/.test(entityId)) {
    throw new SinvalContractError('entityId must not contain CR or LF characters.');
  }
  return entityId;
}

/**
 * Define a shared, compile-time checked sinval invalidation contract.
 *
 * Enforces ADR-001: events carry only a validated scope key, event type, and
 * optional opaque entity ID—never mutable row attributes or PII.
 */
export function defineSinvalContract<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<Extract<keyof TScopes, string>>>,
>(input: SinvalContractInput<TScopes, TEvents>): SinvalContract<TScopes, TEvents> {
  for (const scopeName of Object.keys(input.scopes)) {
    if (!SCOPE_NAME_RE.test(scopeName)) {
      throw new SinvalContractError(`Invalid scope name: "${scopeName}"`);
    }
  }

  for (const [eventName, def] of Object.entries(input.events)) {
    if (!EVENT_NAME_RE.test(eventName)) {
      throw new SinvalContractError(`Invalid event name: "${eventName}"`);
    }
    if (eventName.startsWith('sinval.')) {
      throw new SinvalContractError(
        `Event name "${eventName}" uses reserved "sinval." control prefix.`,
      );
    }
    if (!(def.scope in input.scopes)) {
      throw new SinvalContractError(
        `Event "${eventName}" references unknown scope "${def.scope}".`,
      );
    }
  }

  function encodeScope<K extends Extract<keyof TScopes, string>>(
    scopeName: K,
    params: z.input<TScopes[K]>,
  ): string {
    const schema = input.scopes[scopeName];
    if (!schema) {
      throw new SinvalContractError(`Unknown scope: "${scopeName}"`);
    }
    const parsed = schema.parse(params);
    return encodeScopeKey(scopeName, parsed);
  }

  function validateEmit<E extends Extract<keyof TEvents, string>>(
    eventType: E,
    emitInput: {
      readonly scope: z.input<TScopes[TEvents[E]['scope']]>;
      readonly entityId?: string | null;
    },
  ) {
    const def = input.events[eventType];
    if (!def) {
      throw new SinvalContractError(`Unknown event type: "${eventType}"`);
    }
    const scopeName = def.scope;
    const scopeKey = encodeScope(scopeName, emitInput.scope);
    const entityId = validateEntityId(emitInput.entityId, def.hasEntityId === true);
    return { scopeName, scopeKey, eventType, entityId };
  }

  return {
    scopes: input.scopes,
    events: input.events,
    encodeScope,
    validateEmit,
  };
}
