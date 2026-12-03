import type { EventDefinition, ScopeSchema, SinvalContract } from '@sinvaljs/core';
import type { QueryExecutor } from './executor.js';
import { assertValidIdent } from './schema.js';

export interface SinvalContractRows {
  readonly scopes: readonly { readonly scopeName: string; readonly paramNames: string[] | null }[];
  readonly events: readonly {
    readonly eventType: string;
    readonly scopeName: string;
    readonly hasEntityId: boolean;
  }[];
}

export interface SinvalContractSyncResult {
  readonly scopes: number;
  readonly events: number;
  /** Scopes whose parameter names could not be read, so `sinval_emit_hint` can't check them. */
  readonly scopesWithoutParamNames: readonly string[];
}

/**
 * The parameter names of a scope schema, when the validation library exposes them: Zod's
 * `shape`, Valibot's `entries`, or a Standard JSON Schema's `properties`. `null` otherwise; the
 * SQL check then accepts any parameter names for that scope.
 */
export function scopeParamNames(schema: ScopeSchema): string[] | null {
  const s = schema as unknown as {
    shape?: unknown;
    entries?: unknown;
    '~standard'?: { jsonSchema?: { input?: (o: { target: string }) => unknown } };
  };
  for (const candidate of [s.shape, s.entries]) {
    if (candidate !== null && typeof candidate === 'object' && !Array.isArray(candidate)) {
      return Object.keys(candidate).sort();
    }
  }
  const toJson = s['~standard']?.jsonSchema?.input;
  if (typeof toJson === 'function') {
    try {
      const json = toJson({ target: 'draft-2020-12' }) as { properties?: unknown } | null;
      if (json?.properties !== null && typeof json?.properties === 'object') {
        return Object.keys(json.properties).sort();
      }
    } catch {
      // Not convertible; fall through.
    }
  }
  return null;
}

/** The rows `syncSinvalContract` writes for a contract. */
export function contractRows<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<Extract<keyof TScopes, string>>>,
>(contract: SinvalContract<TScopes, TEvents>): SinvalContractRows {
  return {
    scopes: Object.entries(contract.scopes).map(([scopeName, schema]) => ({
      scopeName,
      paramNames: scopeParamNames(schema),
    })),
    events: Object.entries(contract.events).map(([eventType, def]) => ({
      eventType,
      scopeName: def.scope,
      hasEntityId: def.hasEntityId === true,
    })),
  };
}

/**
 * Write a contract's scope names, parameter names and event types to `sinval_contract_scopes` and
 * `sinval_contract_events`, replacing what was there, in one statement (so concurrent
 * `sinval_emit_hint` calls see the old contract or the new one, never a mix).
 *
 * Once the events table has rows, `sinval_emit_hint` rejects unknown event types, an event used
 * with the wrong scope, an entity ID on an event without `hasEntityId`, and unknown parameter
 * names. Parameter *values* are only validated in TypeScript.
 */
export async function syncSinvalContract<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<Extract<keyof TScopes, string>>>,
>(
  executor: QueryExecutor,
  contract: SinvalContract<TScopes, TEvents>,
  options: { readonly schema?: string } = {},
): Promise<SinvalContractSyncResult> {
  const s = `"${assertValidIdent(options.schema ?? 'public', 'schema name')}"`;
  const rows = contractRows(contract);
  const scopes = JSON.stringify(
    rows.scopes.map((r) => ({ scope_name: r.scopeName, param_names: r.paramNames })),
  );
  const events = JSON.stringify(
    rows.events.map((r) => ({
      event_type: r.eventType,
      scope_name: r.scopeName,
      has_entity_id: r.hasEntityId,
    })),
  );
  await executor.query(
    `WITH s_in AS (
       SELECT * FROM jsonb_to_recordset($1::jsonb) AS x(scope_name text, param_names text[])
     ), e_in AS (
       SELECT * FROM jsonb_to_recordset($2::jsonb)
         AS x(event_type text, scope_name text, has_entity_id boolean)
     ), up_s AS (
       INSERT INTO ${s}."sinval_contract_scopes" (scope_name, param_names)
       SELECT scope_name, param_names FROM s_in
       ON CONFLICT (scope_name) DO UPDATE SET param_names = EXCLUDED.param_names
       RETURNING 1
     ), del_s AS (
       DELETE FROM ${s}."sinval_contract_scopes"
       WHERE scope_name NOT IN (SELECT scope_name FROM s_in)
       RETURNING 1
     ), up_e AS (
       INSERT INTO ${s}."sinval_contract_events" (event_type, scope_name, has_entity_id)
       SELECT event_type, scope_name, has_entity_id FROM e_in
       ON CONFLICT (event_type) DO UPDATE
         SET scope_name = EXCLUDED.scope_name, has_entity_id = EXCLUDED.has_entity_id
       RETURNING 1
     ), del_e AS (
       DELETE FROM ${s}."sinval_contract_events"
       WHERE event_type NOT IN (SELECT event_type FROM e_in)
       RETURNING 1
     )
     SELECT (SELECT count(*) FROM up_s) + (SELECT count(*) FROM del_s)
          + (SELECT count(*) FROM up_e) + (SELECT count(*) FROM del_e) AS changed`,
    [scopes, events],
  );
  return {
    scopes: rows.scopes.length,
    events: rows.events.length,
    scopesWithoutParamNames: rows.scopes
      .filter((r) => r.paramNames === null)
      .map((r) => r.scopeName),
  };
}
