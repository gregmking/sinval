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
  /** Present only on the root `db` object returned by `drizzle()`, never on a transaction. */
  readonly $client?: unknown;
  readonly session?: {
    readonly client?: unknown;
  };
}

function isQueryExecutor(value: unknown): value is QueryExecutor {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as { query?: unknown }).query === 'function'
  );
}

/** Heuristic: `pg.Pool` exposes `totalCount`; pool wrappers usually keep "Pool" in the class name. */
function isPoolLike(value: object): boolean {
  if (typeof (value as { totalCount?: unknown }).totalCount === 'number') {
    return true;
  }
  const proto: unknown = Object.getPrototypeOf(value);
  const ctor = (proto as { constructor?: { name?: unknown } } | null)?.constructor;
  return typeof ctor?.name === 'string' && ctor.name.includes('Pool');
}

/**
 * Adapt a Drizzle node-postgres transaction (`db.transaction(async (tx) => ...)`) into a
 * `QueryExecutor` without coupling `@sinval/pg` to `drizzle-orm`.
 *
 * Returns the transaction's dedicated `PoolClient`, so `emit()` runs inside the same transaction
 * as your domain writes. Passing the root `db` (or anything backed by a `pg.Pool`) throws: each
 * pool query may run on a different connection outside the transaction, which would silently
 * reintroduce the dual-write bug the outbox exists to prevent.
 */
export function fromDrizzle(txLike: object): QueryExecutor {
  const tx = txLike as DrizzleLikeTx;
  if (tx.$client !== undefined) {
    throw new Error(
      'fromDrizzle() received the root Drizzle `db`, not a transaction. Call it with the `tx` passed to `db.transaction(async (tx) => ...)`.',
    );
  }
  const client = tx.session?.client;
  if (!isQueryExecutor(client)) {
    throw new Error(
      'fromDrizzle(tx) requires a node-postgres Drizzle transaction exposing `session.client`.',
    );
  }
  if (isPoolLike(client)) {
    throw new Error(
      'fromDrizzle(tx) resolved to a pg.Pool rather than a transaction client; emit() would run outside the transaction.',
    );
  }
  return client;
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
  let releaseError: Error | undefined;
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
    } catch (rollbackErr) {
      // The connection is unusable: destroy it instead of returning it to the pool.
      releaseError = rollbackErr instanceof Error ? rollbackErr : new Error(String(rollbackErr));
    }
    throw err;
  } finally {
    client.release(releaseError);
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
