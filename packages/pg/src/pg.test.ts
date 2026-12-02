import { describe, expect, it, vi } from 'vitest';
import { z } from 'zod';
import { defineSinvalContract, SINVAL_REVOKE_EVENT } from '@sinval/core';
import {
  assertNonBypassRlsRole,
  assertValidIdent,
  emitHint,
  emitRevocation,
  fromDrizzle,
  type QueryExecutor,
} from './index.js';

describe('@sinval/pg unit tests', () => {
  const contract = defineSinvalContract({
    scopes: { workspace: z.object({ workspaceId: z.string().min(1) }) },
    events: { 'item.changed': { scope: 'workspace', hasEntityId: true } },
  });

  it('adapts Drizzle transactions via $client or session.client', () => {
    const query = vi.fn(async () => ({ rows: [] }));
    const exec1 = fromDrizzle({ $client: { query } });
    expect(exec1).toEqual({ query });

    const exec2 = fromDrizzle({ session: { client: { query } } });
    expect(exec2).toEqual({ query });

    expect(() => fromDrizzle({})).toThrow();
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
