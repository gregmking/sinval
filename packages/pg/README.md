# @sinvaljs/pg

The PostgreSQL side of [sinval](https://github.com/gregmking/sinval): emit invalidation hints
inside your transactions, and relay committed hints to the hub.

```bash
npm install @sinvaljs/pg pg
```

Requires PostgreSQL 14 or later and Node.js 22 or later. `pg` (node-postgres) is a peer
dependency; Drizzle transactions on node-postgres work through `fromDrizzle(tx)`.

## Emit

```ts
import { emitHint, ensureSinvalSchema, withTenantTransaction } from '@sinvaljs/pg';

await ensureSinvalSchema(pool); // outbox table and partitions; idempotent

await withTenantTransaction(pool, tenantId, async (tx) => {
  await tx.query('UPDATE tasks SET done = true WHERE id = $1', [taskId]);
  await emitHint(tx, contract, 'task.changed', {
    tenantId,
    scope: { projectId },
    entityId: taskId,
  });
});
```

The hint is a row in the same transaction: it exists if and only if the write commits.

## Emit from SQL

`ensureSinvalSchema` also installs SQL functions, so any language can emit in its own
transaction:

```sql
SELECT sinval_emit_hint('acme', 'project', '{"projectId": "7c4a…"}', 'task.changed', '347e…');
```

They build the same scope keys as the TypeScript contract. The package's `sinval` CLI installs
the schema (`sinval schema ensure`) and syncs a contract so SQL emits are checked against it
(`sinval contract sync`); `sinval_hint_on_change` creates a trigger that emits on every row
change. See
[Emitting hints from SQL](https://gregmking.github.io/sinval/guides/emitting-from-sql/).

## Relay

```ts
import { SinvalPgRelay } from '@sinvaljs/pg';

const relay = new SinvalPgRelay({
  connect: async () => {
    const client = new pg.Client({ connectionString });
    await client.connect();
    return client;
  },
  onTick: (tick) => hub.onTick(tick), // a SinvalHub from @sinvaljs/server
});
await relay.start();
```

The relay reads committed hints by comparing PostgreSQL snapshots (`pg_snapshot`), so a
transaction that commits late is never skipped, which a `BIGSERIAL` or timestamp poller can do
([ADR-002](https://github.com/gregmking/sinval/blob/main/docs/adr/002-snapshot-diff-outbox-and-wakeups.md)).
It needs a session-mode connection. Run it on every instance: an advisory lock picks one leader.
It also maintains the outbox partitions and drops expired ones (`retainForMs`, default one hour),
without blocking writers
([ADR-003](https://github.com/gregmking/sinval/blob/main/docs/adr/003-xid8-partitioning-and-retention.md)).

Wakeups are `'poll'` by default (25 to 250 ms). `'notify'` adds a `pg_notify` per emitting
transaction for lower latency; see
[the benchmarks](https://github.com/gregmking/sinval/blob/main/benchmarks/v1-results.md) for the
cost.

## Also here

- `emitRevocation(tx, { tenantId, principalId, scopeKey })`: close a user's access to a scope on
  every open connection, ordered with your data changes.
- `readSinvalEpoch(tx)`: the snapshot a `REPEATABLE READ` response was read at, for
  `X-Sinval-Epoch`.
- `withTenantTransaction(pool, tenantId, fn)`: sets `app.tenant_id` for the transaction only, for
  `FORCE ROW LEVEL SECURITY` policies; `assertNonBypassRlsRole(executor)` checks at startup that
  the role cannot bypass them.

## License

MIT
