import { type Pool, type PoolClient } from 'pg';

/**
 * Minimal structural SQL execution contract satisfied by `pg.Pool`,
 * `pg.PoolClient`, and thin ORM transaction wrappers like `fromDrizzle(tx)`.
 */
export interface QueryExecutor {
  // eslint-disable-next-line @typescript-eslint/no-unnecessary-type-parameters
  query<T extends object = Record<string, unknown>>(
    text: string,
    values?: readonly unknown[],
  ): Promise<{ readonly rows: readonly T[] }>;
}

interface DrizzleLikeTx {
  readonly $client?: QueryExecutor;
  readonly session?: {
    readonly client?: QueryExecutor;
  };
}

/**
 * Adapt a Drizzle node-postgres transaction (`db.transaction(async (tx) => ...)`)
 * into a `QueryExecutor` without coupling `@sinval/pg` to `drizzle-orm`.
 */
export function fromDrizzle(tx: DrizzleLikeTx): QueryExecutor {
  if (tx.$client && typeof tx.$client.query === 'function') {
    return tx.$client;
  }
  if (tx.session?.client && typeof tx.session.client.query === 'function') {
    return tx.session.client;
  }
  throw new Error(
    'fromDrizzle(tx) requires a node-postgres Drizzle transaction exposing `$client` or `session.client`.',
  );
}

export interface TenantTxOptions {
  /** PostgreSQL custom GUC name read by your RLS policies. Defaults to `app.tenant_id`. */
  readonly settingName?: string;
}

const GUC_NAME_RE = /^[a-z_][a-z0-9_]*\.[a-z_][a-z0-9_]*$/;

/**
 * Execute `fn` inside a PostgreSQL transaction with transaction-local
 * `set_config('<settingName>', tenantId, true)` so pooled connections can never
 * leak tenant identity across requests.
 */
export async function withTenantTransaction<T>(
  pool: Pool,
  tenantId: string,
  fn: (client: PoolClient) => Promise<T>,
  options: TenantTxOptions = {},
): Promise<T> {
  const settingName = options.settingName ?? 'app.tenant_id';
  if (!GUC_NAME_RE.test(settingName)) {
    throw new Error(`Invalid PostgreSQL GUC setting name: "${settingName}"`);
  }
  if (tenantId.length === 0) {
    throw new Error('tenantId must be a non-empty string.');
  }

  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    // Third argument `true` scopes the GUC strictly to the current transaction.
    await client.query('SELECT set_config($1, $2, true)', [settingName, tenantId]);
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      // Preserve the original failure if ROLLBACK also fails on a broken socket.
    }
    throw err;
  } finally {
    client.release();
  }
}

/**
 * Verify that the connected database role is NOT a superuser and does NOT have
 * `BYPASSRLS`, ensuring `FORCE ROW LEVEL SECURITY` cannot be silently bypassed.
 */
export async function assertNonBypassRlsRole(executor: QueryExecutor): Promise<{
  readonly roleName: string;
}> {
  const res = await executor.query<{
    rolname: string;
    rolsuper: boolean;
    rolbypassrls: boolean;
  }>(
    `SELECT rolname, rolsuper, rolbypassrls
     FROM pg_roles
     WHERE rolname = current_user`,
  );
  const row = res.rows[0];
  if (!row) {
    throw new Error('Unable to inspect current PostgreSQL role in pg_roles.');
  }
  if (row.rolsuper || row.rolbypassrls) {
    throw new Error(
      `Role "${row.rolname}" bypasses PostgreSQL RLS (rolsuper=${row.rolsuper}, rolbypassrls=${row.rolbypassrls}). Connect application pools as a restricted non-owner role.`,
    );
  }
  return { roleName: row.rolname };
}
