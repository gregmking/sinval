---
title: Emitting from SQL
description: Emit hints from Python, Go, Ruby, Java, .NET or plain SQL, in your own transactions.
---

Any backend that can run a SQL statement inside its own transaction can emit sinval hints:
Python, Go, Ruby, Java, .NET, or a Node app that prefers SQL. Every function is listed in the
[SQL functions reference](/sinval/reference/sql-functions/). They are installed
next to the outbox, in the same schema, by `ensureSinvalSchema` or the `sinval` CLI. The design
and its trade-offs are in
[ADR-009](https://github.com/gregmking/sinval/blob/main/docs/adr/009-polyglot-emission-and-standalone-service.md).

## Install

From any machine with Node.js 22 or later:

```bash
npx -p @sinvaljs/pg -p pg sinval schema ensure --database-url "$DATABASE_URL"
```

This creates the outbox, its partitions, the functions and the (empty) contract tables. It is
idempotent; run it from your migrations or deploy step. `--schema <name>` puts everything in
another schema (default `public`). The relay keeps the partitions topped up afterwards.

## Emit

In the same transaction as the write:

```sql
BEGIN;
UPDATE tasks SET done = true WHERE id = '347e…';
SELECT sinval_emit_hint(
  'acme',                        -- tenant_id
  'project',                     -- scope name
  '{"projectId": "7c4a…"}',      -- scope parameters (jsonb)
  'task.changed',                -- event type
  '347e…'                        -- entity_id, optional
);
COMMIT;
```

The hint is a row in your transaction: it exists if and only if the write commits. The function
returns the scope key it wrote.

Revoking a user's access to a scope, in the transaction that changes their permissions:

```sql
SELECT sinval_emit_revocation('acme', 'u_123', sinval_scope_key('project', '{"projectId": "7c4a…"}'));
```

For lower latency with `wakeup: 'notify'` on the relay, pass the channel:
`sinval_emit_hint(..., notify_channel => 'sinval_wake')`.

### Django

```python
import json
from django.db import connection, transaction

with transaction.atomic():
    task.done = True
    task.save()
    with connection.cursor() as cur:
        cur.execute(
            "SELECT sinval_emit_hint(%s, 'project', %s::jsonb, 'task.changed', %s)",
            [tenant_id, json.dumps({"projectId": str(task.project_id)}), str(task.id)],
        )
```

### Go (pgx)

```go
tx, err := pool.Begin(ctx)
if err != nil {
    return err
}
defer tx.Rollback(ctx)
if _, err := tx.Exec(ctx, `UPDATE tasks SET done = true WHERE id = $1`, taskID); err != nil {
    return err
}
params, _ := json.Marshal(map[string]string{"projectId": projectID})
if _, err := tx.Exec(ctx,
    `SELECT sinval_emit_hint($1, 'project', $2::jsonb, 'task.changed', $3)`,
    tenantID, string(params), taskID); err != nil {
    return err
}
return tx.Commit(ctx)
```

## Epochs for responses

The browser bridge keeps an older response from overwriting newer data by comparing each
response's `X-Sinval-Epoch` header (see [Epochs](/sinval/concepts/epochs/)). `sinval_epoch()` returns that value for the calling
transaction, exactly as `readSinvalEpoch` does in TypeScript. Call it last, inside the transaction
that read (or wrote) the response's data:

```sql
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT id, title, done FROM tasks WHERE project_id = $1;
SELECT sinval_epoch();  -- send as X-Sinval-Epoch
COMMIT;
```

It returns `NULL` under `READ COMMITTED`, where each statement sees a different snapshot and no
single epoch describes the data, and in the rare case the epoch would be too large. Send no
header then; the response is still correct, just unfenced. The
[Django and Go examples](https://github.com/gregmking/sinval/tree/main/examples/polyglot) set the header on every response.

## Scope keys

`sinval_scope_key(name, params)` builds exactly the key the TypeScript contract builds, so a
browser that subscribed with `contract.encodeScope('project', { projectId })` receives the hint.
Parameter values may be strings, booleans, or integers up to 2⁵³ − 1; pass any other number as
a string. Shared test vectors hold the SQL and TypeScript encoders to the same output, and are
published for other implementations:
[`@sinvaljs/core/conformance/scope-key-vectors.json`](https://github.com/gregmking/sinval/blob/main/packages/core/conformance/scope-key-vectors.json).

## Check hints against your contract

By itself, SQL checks only the shape of a hint. If your contract is defined in TypeScript (for
the browser), sync it to the database so typos in event or parameter names fail the transaction
instead of silently missing:

```bash
npx -p @sinvaljs/pg -p pg sinval contract sync --contract ./dist/contract.js --database-url "$DATABASE_URL"
```

The module's `contract` export (or `--export <name>`, or its default export) is written to
`sinval_contract_scopes` and `sinval_contract_events`. From then on `sinval_emit_hint` rejects:

- event types not in the contract;
- an event used with a scope other than its own;
- an entity ID on an event without `hasEntityId: true`;
- parameter names the scope doesn't define.

Parameter _values_ are only validated in TypeScript: from SQL, `projectId: "not-a-uuid"` is
accepted, and routes to a scope no client subscribes to. Syncing an empty contract turns the
check off. In TypeScript, `syncSinvalContract(pool, contract)` does the same as the CLI.

## Hints without touching application code: triggers

```sql
SELECT sinval_hint_on_change(
  'tasks',                        -- table
  'tenant_id',                    -- tenant column
  'project',                      -- scope
  '{"projectId": "project_id"}',  -- scope parameter -> column
  'task.changed',                 -- event type
  entity_column => 'id'
);
```

This creates a row trigger (`sinval_task_changed`) that emits after every insert, update and
delete. An update that moves a row to another scope emits for both; an update that changes
nothing emits nothing; a row whose scope can't be built (a `NULL` parameter column) fails the
write. Drop it with `DROP TRIGGER sinval_task_changed ON tasks`.

It is a convenience with costs:

- **One hint per row.** A 10,000-row `UPDATE` writes 10,000 outbox rows; in the benchmark it took
  about 0.8 s instead of 35 ms. The browser coalesces the burst into one refetch per query, but
  the write is slower and the outbox grows. For bulk jobs, disable the trigger and emit one hint
  per scope yourself.
- **Only what it sees.** `TRUNCATE`, and changes that matter to a scope without touching this
  table's rows, emit nothing.

## Permissions

The functions run with the caller's privileges (`SECURITY INVOKER`): the role your application
writes with needs `INSERT` on `sinval_outbox` and `EXECUTE` on the functions (PostgreSQL grants
`EXECUTE` to `PUBLIC` by default), plus `SELECT` on the contract tables if you sync one.

## Serving the stream

Emitting is half of it. Browsers also need the SSE route, which runs the relay and the hub. If your
backend isn't Node.js, run the [standalone service](/sinval/guides/standalone-service/) beside it.
