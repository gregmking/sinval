// Workstream B1 (ADR-009): emitting from SQL. The SQL scope-key encoder must agree with
// encodeScopeKey on every input, or hints are routed to scopes nobody subscribed to.
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import fc from 'fast-check';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type { PoolClient } from 'pg';
import { z } from 'zod';
import { defineSinvalContract, encodeScopeKey, type ScopeParamValue } from '@sinvaljs/core';
import {
  emitHint,
  emitRevocation,
  ensureSinvalSchema,
  readSinvalEpoch,
  runSinvalCli,
  scopeParamNames,
  syncSinvalContract,
} from '@sinvaljs/pg';
import { startTestPostgres, type TestPostgresHarness } from './test-db.js';

interface Vectors {
  readonly vectors: readonly {
    readonly name: string;
    readonly scope: string;
    readonly params: Record<string, ScopeParamValue>;
    readonly key: string;
  }[];
  readonly invalidScopeNames: readonly string[];
  readonly sqlRejects: readonly { readonly name: string; readonly params: unknown }[];
}

const spec = JSON.parse(
  readFileSync(
    fileURLToPath(new URL('../../core/conformance/scope-key-vectors.json', import.meta.url)),
    'utf8',
  ),
) as Vectors;

const contract = defineSinvalContract({
  scopes: {
    project: z.object({ projectId: z.string() }),
    board: z.object({ boardId: z.string(), lane: z.number().int() }),
  },
  events: {
    'task.changed': { scope: 'project', hasEntityId: true },
    'project.renamed': { scope: 'project' },
    'card.moved': { scope: 'board', hasEntityId: true },
  },
});

interface OutboxRow {
  tenant_id: string;
  scope_key: string;
  event_type: string;
  entity_id: string | null;
}

describe('B1: emitting from SQL', () => {
  let db: TestPostgresHarness;
  let schema: string;

  beforeAll(async () => {
    db = await startTestPostgres();
    schema = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema, txidSpan: 1_000_000n });
  });

  afterAll(async () => {
    await db.stop();
  });

  async function sqlKey(scope: string, params: unknown, fn = 'sinval_scope_key'): Promise<string> {
    const res = await db.pool.query<{ key: string }>(
      `SELECT "${schema}".${fn}($1, $2::jsonb) AS key`,
      [scope, JSON.stringify(params)],
    );
    return res.rows[0]!.key;
  }

  async function outbox(s = schema): Promise<OutboxRow[]> {
    const res = await db.pool.query<OutboxRow>(
      `SELECT tenant_id, scope_key, event_type, entity_id FROM "${s}"."sinval_outbox"
       ORDER BY txid, seq`,
    );
    return res.rows;
  }

  async function freshSchema(): Promise<string> {
    const s = await db.createIsolatedSchema();
    await ensureSinvalSchema(db.pool, { schema: s, txidSpan: 1_000_000n });
    return s;
  }

  describe('sinval_scope_key', () => {
    it.each(spec.vectors.map((v) => [v.name, v] as const))('vector: %s', async (_, v) => {
      expect(await sqlKey(v.scope, v.params)).toBe(v.key);
    });

    it('rejects the invalid scope names, and inputs only TypeScript validation would catch', async () => {
      for (const name of spec.invalidScopeNames) {
        await expect(sqlKey(name, {}), name).rejects.toThrow(/Invalid scope name/);
      }
      for (const r of spec.sqlRejects) {
        await expect(sqlKey('doc', r.params), r.name).rejects.toThrow(/Scope parameter/);
      }
      await expect(sqlKey('doc', [1])).rejects.toThrow(/must be a JSON object/);
    });

    it('renders integral JSON numbers as JavaScript would, whatever their JSON spelling', async () => {
      const res = await db.pool.query<{ key: string }>(
        `SELECT "${schema}".sinval_scope_key('p', '{"a": 1.0, "b": -0, "c": 1e2, "d": 12.000}') AS key`,
      );
      expect(res.rows[0]!.key).toBe(encodeScopeKey('p', { a: 1, b: -0, c: 100, d: 12 }));
    });

    it('property: random parameter objects encode identically in TypeScript and SQL', async () => {
      // PostgreSQL text cannot hold NUL; everything else, including astral characters, is fair.
      const text = fc
        .oneof(fc.string(), fc.string({ unit: 'binary' }), fc.constantFrom('a', 'B', '_', 'é'))
        .filter((s) => !s.includes('\u0000') && s !== '__proto__');
      const value = fc.oneof(
        text,
        fc.integer({ min: Number.MIN_SAFE_INTEGER, max: Number.MAX_SAFE_INTEGER }),
        fc.boolean(),
      );
      const params = fc.dictionary(text, value, { maxKeys: 6 });
      let runs = 0;
      await fc.assert(
        fc.asyncProperty(params, async (p) => {
          runs++;
          expect(await sqlKey('scope', p)).toBe(encodeScopeKey('scope', p));
        }),
        { numRuns: 300, seed: 20261203 },
      );
      expect(runs).toBe(300);
    });

    // Negative controls (ADR-008): plausible wrong encoders must fail the vectors, or the vectors
    // prove nothing.
    it.each([
      ['parameters left unsorted (jsonb storage order)', ''],
      ['sorted by code point (COLLATE "C")', 'ORDER BY p.key COLLATE "C"'],
      ['sorted by the database collation', 'ORDER BY p.key'],
    ])('negative control: an encoder with %s fails the vectors', async (_, orderBy) => {
      const def = await db.pool.query<{ def: string }>(
        `SELECT pg_get_functiondef('"${schema}".sinval_scope_key(text, jsonb)'::regprocedure) AS def`,
      );
      const original = def.rows[0]!.def;
      const sortClause = `ORDER BY "${schema}".sinval_utf16_units(p.key)`;
      expect(original).toContain(sortClause);
      const mutant = original
        .replace(sortClause, orderBy)
        .replace(
          /FUNCTION\s+\S+\.sinval_scope_key\(/,
          `FUNCTION "${schema}".sinval_scope_key_mutant(`,
        );
      await db.pool.query(mutant);
      const failures: string[] = [];
      for (const v of spec.vectors) {
        if ((await sqlKey(v.scope, v.params, 'sinval_scope_key_mutant')) !== v.key) {
          failures.push(v.name);
        }
      }
      expect(failures.length).toBeGreaterThan(0);
      await db.pool.query(`DROP FUNCTION "${schema}".sinval_scope_key_mutant(text, jsonb)`);
    });
  });

  describe('sinval_emit_hint and sinval_emit_revocation', () => {
    it('write the same outbox rows as emitHint and emitRevocation', async () => {
      const viaTs = await freshSchema();
      const viaSql = await freshSchema();
      const hints = [
        {
          event: 'task.changed' as const,
          scope: 'project',
          params: { projectId: '7c4a' },
          entityId: 'task-1',
        },
        {
          event: 'project.renamed' as const,
          scope: 'project',
          params: { projectId: 'café / 😀' },
          entityId: null,
        },
        {
          event: 'card.moved' as const,
          scope: 'board',
          params: { lane: 3, boardId: 'b&1' },
          entityId: 'card-9',
        },
      ];
      for (const h of hints) {
        await emitHint(
          db.pool,
          contract,
          h.event,
          { tenantId: 'acme', scope: h.params, entityId: h.entityId },
          { schema: viaTs },
        );
        await db.pool.query(`SELECT "${viaSql}".sinval_emit_hint($1, $2, $3::jsonb, $4, $5)`, [
          'acme',
          h.scope,
          JSON.stringify(h.params),
          h.event,
          h.entityId,
        ]);
      }
      const revocation = {
        tenantId: 'acme',
        principalId: 'u_1',
        scopeKey: 'project:projectId=7c4a',
      };
      await emitRevocation(db.pool, revocation, { schema: viaTs });
      await db.pool.query(`SELECT "${viaSql}".sinval_emit_revocation($1, $2, $3)`, [
        revocation.tenantId,
        revocation.principalId,
        revocation.scopeKey,
      ]);

      const tsRows = await outbox(viaTs);
      expect(tsRows).toHaveLength(4);
      expect(await outbox(viaSql)).toEqual(tsRows);
    });

    it('validate what TypeScript validates without a contract', async () => {
      const s = await freshSchema();
      const emit = (tenant: string, event: string, entity: string | null) =>
        db.pool.query(`SELECT "${s}".sinval_emit_hint($1, 'p', '{}', $2, $3)`, [
          tenant,
          event,
          entity,
        ]);
      await expect(emit('', 'a.b', null)).rejects.toThrow(/tenantId/);
      await expect(emit('t', 'Bad', null)).rejects.toThrow(/Invalid event name/);
      await expect(emit('t', 'sinval.revoked', null)).rejects.toThrow(/reserved/);
      await expect(emit('t', 'a.b', '')).rejects.toThrow(/between 1 and 128/);
      await expect(emit('t', 'a.b', 'x\r\ny')).rejects.toThrow(/CR or LF/);
      // 128 UTF-16 code units is the limit, as String.length counts them: 64 emoji fit, 65 don't.
      await expect(emit('t', 'a.b', '😀'.repeat(64))).resolves.toBeDefined();
      await expect(emit('t', 'a.b', '😀'.repeat(65))).rejects.toThrow(/between 1 and 128/);
      await expect(
        db.pool.query(`SELECT "${s}".sinval_emit_revocation('t', '', 'p')`),
      ).rejects.toThrow(/non-empty/);
      expect(await outbox(s)).toHaveLength(1);
    });

    it('roll back with the caller’s transaction', async () => {
      const s = await freshSchema();
      const client = await db.pool.connect();
      try {
        await client.query('BEGIN');
        await client.query(`SELECT "${s}".sinval_emit_hint('t', 'p', '{}', 'a.b')`);
        await client.query('ROLLBACK');
      } finally {
        client.release();
      }
      expect(await outbox(s)).toEqual([]);
    });

    it('ring the notify doorbell only when asked, on commit', async () => {
      const s = await freshSchema();
      const listener = await db.createSessionClient();
      const heard: string[] = [];
      listener.on('notification', (n) => heard.push(n.channel));
      await listener.query('LISTEN sinval_wake_sql');
      try {
        await db.pool.query(`SELECT "${s}".sinval_emit_hint('t', 'p', '{}', 'a.b')`);
        await db.pool.query(
          `SELECT "${s}".sinval_emit_hint('t', 'p', '{}', 'a.b', notify_channel => 'sinval_wake_sql')`,
        );
        await db.pool.query(
          `SELECT "${s}".sinval_emit_revocation('t', 'u', 'p', notify_channel => 'sinval_wake_sql')`,
        );
        await expect.poll(() => heard.length, { timeout: 2000 }).toBe(2);
        await expect(
          db.pool.query(
            `SELECT "${s}".sinval_emit_hint('t', 'p', '{}', 'a.b', NULL, 'Bad-Channel')`,
          ),
        ).rejects.toThrow(/notify channel/);
      } finally {
        await listener.end();
      }
    });
  });

  describe('sinval_epoch', () => {
    /** Run `body` in a transaction and compare sinval_epoch() with readSinvalEpoch at the end. */
    async function both(
      isolation: string,
      body: (c: PoolClient) => Promise<void>,
    ): Promise<{ sql: string | null; ts: string | null }> {
      const c = await db.pool.connect();
      try {
        await c.query(`BEGIN ISOLATION LEVEL ${isolation}`);
        await body(c);
        const sql = (await c.query<{ e: string | null }>(`SELECT "${schema}".sinval_epoch() AS e`))
          .rows[0]!.e;
        const ts = (await readSinvalEpoch(c)).epoch;
        await c.query('ROLLBACK');
        return { sql, ts };
      } finally {
        c.release();
      }
    }

    /** Hold `n` transactions open with txids, so later snapshots list them as in progress. */
    async function holdOpen(n: number): Promise<() => Promise<void>> {
      const clients: PoolClient[] = [];
      for (let i = 0; i < n; i++) {
        const c = await db.pool.connect();
        await c.query('BEGIN');
        await c.query('SELECT pg_current_xact_id()');
        clients.push(c);
      }
      // A snapshot lists in-progress ids only below the latest completed one.
      if (n > 0) await burnTxids(1);
      return async () => {
        for (const c of clients) {
          await c.query('ROLLBACK');
          c.release();
        }
      };
    }

    /** Commit `n` transactions that each take a txid. */
    async function burnTxids(n: number): Promise<void> {
      await db.pool.query(
        `DO $$ BEGIN FOR i IN 1..${n} LOOP PERFORM pg_current_xact_id(); COMMIT; END LOOP; END $$`,
      );
    }

    const write = (c: PoolClient) =>
      c.query(`SELECT "${schema}".sinval_emit_revocation('t', 'p', 'k')`);

    it('is NULL under READ COMMITTED, like readSinvalEpoch', async () => {
      expect(await both('READ COMMITTED', async () => {})).toEqual({ sql: null, ts: null });
    });

    it('matches readSinvalEpoch for a reader', async () => {
      const release = await holdOpen(2);
      try {
        const r = await both('REPEATABLE READ', async (c) => {
          await c.query('SELECT 1');
        });
        expect(r.sql).toMatch(/^e1:\d+:\d+:\d+,\d+/);
        expect(r.sql).toBe(r.ts);
      } finally {
        await release();
      }
    });

    it('matches readSinvalEpoch for a writer whose txid is past its snapshot', async () => {
      const release = await holdOpen(2);
      try {
        for (const isolation of ['REPEATABLE READ', 'SERIALIZABLE']) {
          const r = await both(isolation, async (c) => {
            await c.query('SELECT 1'); // takes the snapshot
            await burnTxids(5); // txids between the snapshot's xmax and ours
            await write(c);
          });
          expect(r.ts).not.toBeNull();
          expect(r.sql).toBe(r.ts);
        }
      } finally {
        await release();
      }
    });

    it('matches readSinvalEpoch for a writer that wrote first', async () => {
      const r = await both('REPEATABLE READ', async (c) => {
        await write(c);
      });
      expect(r.ts).not.toBeNull();
      expect(r.sql).toBe(r.ts);
    });

    it('is NULL when the writer is too far past its snapshot, like readSinvalEpoch', async () => {
      const r = await both('REPEATABLE READ', async (c) => {
        await c.query('SELECT 1');
        await burnTxids(300);
        await write(c);
      });
      expect(r).toEqual({ sql: null, ts: null });
    });

    it('agrees across random interleavings', async () => {
      const cases = fc.sample(
        fc.record({
          held: fc.integer({ min: 0, max: 4 }),
          burn: fc.integer({ min: 0, max: 20 }),
          writes: fc.boolean(),
        }),
        { numRuns: 15, seed: 9 },
      );
      for (const { held, burn, writes } of cases) {
        const release = await holdOpen(held);
        try {
          const r = await both('REPEATABLE READ', async (c) => {
            await c.query('SELECT 1');
            await burnTxids(burn);
            if (writes) await write(c);
          });
          expect(r.sql).toBe(r.ts);
        } finally {
          await release();
        }
      }
    });
  });

  describe('the synced contract', () => {
    it('reads parameter names from the schema library', () => {
      expect(scopeParamNames(contract.scopes.board)).toEqual(['boardId', 'lane']);
      expect(
        scopeParamNames({
          '~standard': { version: 1, vendor: 'x', validate: (v) => ({ value: v as never }) },
        }),
      ).toBeNull();
    });

    it('makes sinval_emit_hint reject what the contract does not define, until it is emptied', async () => {
      const s = await freshSchema();
      const emit = (scope: string, params: object, event: string, entity: string | null = null) =>
        db.pool.query(`SELECT "${s}".sinval_emit_hint('t', $1, $2::jsonb, $3, $4)`, [
          scope,
          JSON.stringify(params),
          event,
          entity,
        ]);

      // No contract synced: any well-formed hint goes.
      await emit('anything', { x: 1 }, 'whatever.happened');

      const result = await syncSinvalContract(db.pool, contract, { schema: s });
      expect(result).toEqual({ scopes: 2, events: 3, scopesWithoutParamNames: [] });
      await emit('project', { projectId: 'p1' }, 'task.changed', 'task-1');
      await expect(emit('project', { projectId: 'p1' }, 'task.deleted')).rejects.toThrow(
        /Unknown event type/,
      );
      await expect(emit('board', { boardId: 'b', lane: 1 }, 'task.changed')).rejects.toThrow(
        /belongs to scope "project"/,
      );
      await expect(emit('project', { projectId: 'p1' }, 'project.renamed', 'x')).rejects.toThrow(
        /hasEntityId/,
      );
      await expect(emit('project', { projectID: 'p1' }, 'task.changed')).rejects.toThrow(
        /no parameter "projectID"/,
      );

      // Re-syncing replaces the contract: removed events are rejected.
      const smaller = defineSinvalContract({
        scopes: { project: z.object({ projectId: z.string() }) },
        events: { 'project.renamed': { scope: 'project' } },
      });
      await syncSinvalContract(db.pool, smaller, { schema: s });
      await expect(emit('project', { projectId: 'p1' }, 'task.changed')).rejects.toThrow(
        /Unknown event type/,
      );
      await emit('project', { projectId: 'p1' }, 'project.renamed');

      // An empty contract turns the check off.
      await syncSinvalContract(db.pool, defineSinvalContract({ scopes: {}, events: {} }), {
        schema: s,
      });
      await emit('anything', {}, 'whatever.happened');
      expect(await outbox(s)).toHaveLength(4);
    });

    it('the CLI installs the schema and syncs a contract module', async () => {
      const s = await db.createIsolatedSchema();
      const url = db.connectionString;
      const logs: string[] = [];
      const log = console.log;
      console.log = (...args: unknown[]) => logs.push(args.join(' '));
      try {
        expect(await runSinvalCli(['schema', 'ensure', '--schema', s, '--database-url', url])).toBe(
          0,
        );
        const fixture = fileURLToPath(new URL('./fixtures/sql-contract.ts', import.meta.url));
        expect(
          await runSinvalCli([
            'contract',
            'sync',
            '--contract',
            fixture,
            '--schema',
            s,
            '--database-url',
            url,
          ]),
        ).toBe(0);
        expect(await runSinvalCli(['contract', 'sync', '--database-url', url])).toBe(1);
        expect(await runSinvalCli(['nonsense'])).toBe(1);
      } finally {
        console.log = log;
      }
      expect(logs.join('\n')).toMatch(/Synced 1 scopes and 1 event types/);
      const events = await db.pool.query<{ event_type: string }>(
        `SELECT event_type FROM "${s}"."sinval_contract_events"`,
      );
      expect(events.rows).toEqual([{ event_type: 'task.changed' }]);
    });
  });

  describe('sinval_hint_on_change', () => {
    it('emits for inserts, real updates, scope moves and deletes, inside the writing transaction', async () => {
      const s = await freshSchema();
      await db.pool.query(`
        CREATE TABLE "${s}".tasks (
          id text PRIMARY KEY, tenant_id text NOT NULL, project_id text, lane int, title text
        )`);
      const res = await db.pool.query<{ name: string }>(
        `SELECT "${s}".sinval_hint_on_change('"${s}".tasks', 'tenant_id', 'project',
           '{"projectId": "project_id"}', 'task.changed', entity_column => 'id') AS name`,
      );
      expect(res.rows[0]!.name).toBe('sinval_task_changed');
      const key = (p: string) => encodeScopeKey('project', { projectId: p });

      await db.pool.query(`INSERT INTO "${s}".tasks VALUES ('t1', 'acme', 'p1', 1, 'a')`);
      await db.pool.query(`UPDATE "${s}".tasks SET title = 'b' WHERE id = 't1'`);
      await db.pool.query(`UPDATE "${s}".tasks SET title = 'b' WHERE id = 't1'`); // no change
      await db.pool.query(`UPDATE "${s}".tasks SET project_id = 'p2' WHERE id = 't1'`);
      const client = await db.pool.connect();
      try {
        await client.query('BEGIN');
        await client.query(`UPDATE "${s}".tasks SET title = 'c' WHERE id = 't1'`);
        await client.query('ROLLBACK');
      } finally {
        client.release();
      }
      await db.pool.query(`DELETE FROM "${s}".tasks WHERE id = 't1'`);

      expect(await outbox(s)).toEqual([
        { tenant_id: 'acme', scope_key: key('p1'), event_type: 'task.changed', entity_id: 't1' },
        { tenant_id: 'acme', scope_key: key('p1'), event_type: 'task.changed', entity_id: 't1' },
        // A move: the new scope and the old one.
        { tenant_id: 'acme', scope_key: key('p2'), event_type: 'task.changed', entity_id: 't1' },
        { tenant_id: 'acme', scope_key: key('p1'), event_type: 'task.changed', entity_id: 't1' },
        { tenant_id: 'acme', scope_key: key('p2'), event_type: 'task.changed', entity_id: 't1' },
      ]);
    });

    it('fails the write rather than emit a hint to the wrong scope, and checks columns up front', async () => {
      const s = await freshSchema();
      await db.pool.query(
        `CREATE TABLE "${s}".cards (id text PRIMARY KEY, tenant_id text, board_id text, lane int)`,
      );
      await expect(
        db.pool.query(
          `SELECT "${s}".sinval_hint_on_change('"${s}".cards', 'tenant_id', 'board',
             '{"boardId": "nope"}', 'card.moved')`,
        ),
      ).rejects.toThrow(/has no column "nope"/);
      await db.pool.query(
        `SELECT "${s}".sinval_hint_on_change('"${s}".cards', 'tenant_id', 'board',
           '{"boardId": "board_id", "lane": "lane"}', 'card.moved', 'id')`,
      );
      await db.pool.query(`INSERT INTO "${s}".cards VALUES ('c1', 'acme', 'b1', 2)`);
      await expect(
        db.pool.query(`INSERT INTO "${s}".cards VALUES ('c2', 'acme', NULL, 2)`),
      ).rejects.toThrow(/must be a string, number or boolean/);
      expect(await outbox(s)).toEqual([
        {
          tenant_id: 'acme',
          scope_key: encodeScopeKey('board', { boardId: 'b1', lane: 2 }),
          event_type: 'card.moved',
          entity_id: 'c1',
        },
      ]);
    });
  });
});
