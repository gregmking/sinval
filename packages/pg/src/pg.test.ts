import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { defineSinvalContract, SINVAL_REVOKE_EVENT } from '@sinvaljs/core';
import {
  assertNonBypassRlsRole,
  assertValidIdent,
  contiguousRunway,
  emitHint,
  emitRevocation,
  fromDrizzle,
  isPgTimeoutError,
  type QueryExecutor,
} from './index.js';

describe('@sinvaljs/pg unit tests', () => {
  const contract = defineSinvalContract({
    scopes: { workspace: z.object({ workspaceId: z.string().min(1) }) },
    events: { 'item.changed': { scope: 'workspace', hasEntityId: true } },
  });

  it('adapts Drizzle transactions via session.client and rejects the root db or pools', () => {
    const query = vi.fn(async () => ({ rows: [] }));
    const txClient = { query };
    expect(fromDrizzle({ session: { client: txClient } })).toBe(txClient);

    // The root `db` has `$client`: emitting through it would run outside the caller's transaction.
    expect(() => fromDrizzle({ $client: { query }, session: { client: txClient } })).toThrow(
      /root Drizzle `db`/,
    );
    // A pool-backed session means the transaction client was not resolved.
    class Pool {
      totalCount = 0;
      query = query;
    }
    expect(() => fromDrizzle({ session: { client: new Pool() } })).toThrow(/pg.Pool/);
    expect(() => fromDrizzle({ session: { client: { query, totalCount: 3 } } })).toThrow(/pg.Pool/);
    expect(() => fromDrizzle({})).toThrow(/session.client/);
  });

  it('measures contiguous partition runway, ignoring gaps and pending detaches', () => {
    const part = (lo: bigint, hi: bigint, detachPending = false) => ({
      tableName: `p_${lo}_${hi}`,
      loTxid: lo,
      hiTxid: hi,
      detachPending,
    });
    expect(contiguousRunway([part(0n, 10n), part(10n, 20n), part(20n, 30n)], 5n)).toBe(25n);
    expect(contiguousRunway([part(0n, 10n), part(20n, 30n)], 5n)).toBe(5n); // gap at 10
    expect(contiguousRunway([part(0n, 10n, true), part(10n, 20n)], 5n)).toBe(0n);
    expect(contiguousRunway([], 5n)).toBe(0n);
  });

  it('classifies lock_timeout and statement_timeout errors', () => {
    expect(isPgTimeoutError({ code: '55P03' })).toBe(true);
    expect(isPgTimeoutError({ code: '57014' })).toBe(true);
    expect(isPgTimeoutError({ code: '55000' })).toBe(false);
    expect(isPgTimeoutError(null)).toBe(false);
  });

  it('validates PostgreSQL identifiers strictly', () => {
    expect(assertValidIdent('public', 'schema')).toBe('public');
    expect(assertValidIdent('sinval_outbox_p_0_100', 'table')).toBe('sinval_outbox_p_0_100');
    expect(() => assertValidIdent('public"; DROP TABLE users; --', 'schema')).toThrow();
    expect(() => assertValidIdent('123bad', 'schema')).toThrow();
  });

  it('emits contentless hints in poll mode without calling pg_notify', async () => {
    const calls: { text: string; values: readonly unknown[] | undefined }[] = [];
    const tx: QueryExecutor = {
      async query(text, values) {
        calls.push({ text, values });
        return { rows: [{ txid: '42', seq: '7' }] as never[] };
      },
    };

    const res = await emitHint(tx, contract, 'item.changed', {
      tenantId: 'tenant-a',
      scope: { workspaceId: 'ws-1' },
      entityId: 'ent-9',
    });

    expect(res).toEqual({ txid: 42n, seq: 7n, scopeKey: 'workspace:workspaceId=ws-1' });
    expect(calls).toHaveLength(1);
    expect(calls[0]!.values).toEqual([
      'tenant-a',
      'workspace:workspaceId=ws-1',
      'item.changed',
      'ent-9',
    ]);
  });

  it('emits zero-payload pg_notify doorbell when wakeup is notify', async () => {
    const calls: { text: string; values: readonly unknown[] | undefined }[] = [];
    const tx: QueryExecutor = {
      async query(text, values) {
        calls.push({ text, values });
        return { rows: [{ txid: '43', seq: '8' }] as never[] };
      },
    };

    await emitHint(
      tx,
      contract,
      'item.changed',
      { tenantId: 'tenant-a', scope: { workspaceId: 'ws-1' } },
      { wakeup: 'notify', notifyChannel: 'custom_wake' },
    );

    expect(calls).toHaveLength(2);
    expect(calls[1]!.text).toContain('pg_notify');
    expect(calls[1]!.values).toEqual(['custom_wake']);
  });

  it('emits sinval.revoked control events', async () => {
    const calls: { text: string; values: readonly unknown[] | undefined }[] = [];
    const tx: QueryExecutor = {
      async query(text, values) {
        calls.push({ text, values });
        return { rows: [{ txid: '55', seq: '12' }] as never[] };
      },
    };

    const res = await emitRevocation(tx, {
      tenantId: 'tenant-a',
      principalId: 'user-7',
      scopeKey: 'workspace:workspaceId=ws-1',
    });
    expect(res.txid).toBe(55n);
    expect(calls[0]!.values).toEqual([
      'tenant-a',
      'workspace:workspaceId=ws-1',
      SINVAL_REVOKE_EVENT,
      'user-7',
    ]);
  });

  it('rejects superuser or BYPASSRLS roles in assertNonBypassRlsRole', async () => {
    const superExec: QueryExecutor = {
      async query() {
        return { rows: [{ rolname: 'postgres', rolsuper: true, rolbypassrls: true }] as never[] };
      },
    };
    await expect(assertNonBypassRlsRole(superExec)).rejects.toThrow(/bypasses PostgreSQL RLS/);

    const safeExec: QueryExecutor = {
      async query() {
        return {
          rows: [{ rolname: 'sinval_app', rolsuper: false, rolbypassrls: false }] as never[],
        };
      },
    };
    await expect(assertNonBypassRlsRole(safeExec)).resolves.toEqual({ roleName: 'sinval_app' });
  });
});
