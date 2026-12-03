import {
  SINVAL_REVOKE_EVENT,
  type EventDefinition,
  type ScopeInputForEvent,
  type ScopeSchema,
  type SinvalContract,
} from '@sinvaljs/core';
import type { QueryExecutor } from './executor.js';
import { assertValidIdent } from './schema.js';

export type SinvalWakeupMode = 'poll' | 'notify';

export const DEFAULT_NOTIFY_CHANNEL = 'sinval_wake';

export interface EmitOptions {
  readonly schema?: string;
  /** Wakeup mode; defaults to `'poll'` (zero commit-time `NotifyQueueLock` contention, ADR-002). */
  readonly wakeup?: SinvalWakeupMode;
  readonly notifyChannel?: string;
}

export interface EmitResult {
  readonly txid: bigint;
  readonly seq: bigint;
  readonly scopeKey: string;
}

/**
 * Emit a contentless invalidation hint inside the caller's PostgreSQL transaction.
 */
export async function emitHint<
  TScopes extends Record<string, ScopeSchema>,
  TEvents extends Record<string, EventDefinition<Extract<keyof TScopes, string>>>,
  E extends Extract<keyof TEvents, string>,
>(
  tx: QueryExecutor,
  contract: SinvalContract<TScopes, TEvents>,
  eventType: E,
  input: {
    readonly tenantId: string;
    readonly scope: ScopeInputForEvent<TScopes, TEvents, E>;
    readonly entityId?: string | null;
  },
  options: EmitOptions = {},
): Promise<EmitResult> {
  if (input.tenantId.length === 0) {
    throw new Error('tenantId must be a non-empty string.');
  }
  const schema = assertValidIdent(options.schema ?? 'public', 'schema name');
  const validated = contract.validateEmit(eventType, {
    scope: input.scope,
    ...(input.entityId !== undefined ? { entityId: input.entityId } : {}),
  });

  const res = await tx.query<{ txid: string; seq: string }>(
    `INSERT INTO "${schema}"."sinval_outbox" (tenant_id, scope_key, event_type, entity_id)
     VALUES ($1, $2, $3, $4)
     RETURNING txid::text AS txid, seq::text AS seq`,
    [input.tenantId, validated.scopeKey, validated.eventType, validated.entityId],
  );
  const row = res.rows[0]!;

  if (options.wakeup === 'notify') {
    const channel = assertValidIdent(
      options.notifyChannel ?? DEFAULT_NOTIFY_CHANNEL,
      'notify channel',
    );
    // Zero-payload doorbell (ADR-002): coalesced per transaction by PostgreSQL.
    await tx.query(`SELECT pg_notify($1, '')`, [channel]);
  }

  return {
    txid: BigInt(row.txid),
    seq: BigInt(row.seq),
    scopeKey: validated.scopeKey,
  };
}

/**
 * Emit a `sinval.revoked` control event inside the permission-change transaction
 * so connected hub replicas prune or close matching subscriptions within bounded latency.
 */
export async function emitRevocation(
  tx: QueryExecutor,
  input: {
    readonly tenantId: string;
    readonly principalId: string;
    readonly scopeKey: string;
  },
  options: EmitOptions = {},
): Promise<EmitResult> {
  if (
    input.tenantId.length === 0 ||
    input.principalId.length === 0 ||
    input.scopeKey.length === 0
  ) {
    throw new Error('tenantId, principalId, and scopeKey must be non-empty strings.');
  }
  const schema = assertValidIdent(options.schema ?? 'public', 'schema name');

  const res = await tx.query<{ txid: string; seq: string }>(
    `INSERT INTO "${schema}"."sinval_outbox" (tenant_id, scope_key, event_type, entity_id)
     VALUES ($1, $2, $3, $4)
     RETURNING txid::text AS txid, seq::text AS seq`,
    [input.tenantId, input.scopeKey, SINVAL_REVOKE_EVENT, input.principalId],
  );
  const row = res.rows[0]!;

  if (options.wakeup === 'notify') {
    const channel = assertValidIdent(
      options.notifyChannel ?? DEFAULT_NOTIFY_CHANNEL,
      'notify channel',
    );
    await tx.query(`SELECT pg_notify($1, '')`, [channel]);
  }

  return {
    txid: BigInt(row.txid),
    seq: BigInt(row.seq),
    scopeKey: input.scopeKey,
  };
}
