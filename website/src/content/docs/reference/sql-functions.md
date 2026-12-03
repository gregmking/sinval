---
title: SQL functions
description: Every SQL function sinval installs, with its signature.
---

`ensureSinvalSchema` and `sinval schema ensure` install these functions in the outbox's schema
(default `public`). They run with the caller's privileges (`SECURITY INVOKER`) and a fixed
`search_path`. How to use them is in [Emitting from SQL](/sinval/guides/emitting-from-sql/).

## sinval_emit_hint

```sql
sinval_emit_hint(
  tenant_id      text,
  scope_name     text,
  params         jsonb,
  event_type     text,
  entity_id      text DEFAULT NULL,
  notify_channel text DEFAULT NULL
) RETURNS text
```

Writes a hint to the outbox in the calling transaction and returns the scope key it wrote. With a
[synced contract](/sinval/guides/emitting-from-sql/#check-hints-against-your-contract), it rejects
unknown event types, an event used with another scope, an entity id on an event without
`hasEntityId`, and unknown parameter names. With `notify_channel`, it also calls
`pg_notify(notify_channel, '')` for relays in `notify` mode.

## sinval_emit_revocation

```sql
sinval_emit_revocation(
  tenant_id      text,
  principal_id   text,
  scope_key      text,
  notify_channel text DEFAULT NULL
) RETURNS void
```

Removes `scope_key` from every open connection of `principal_id` in `tenant_id`, ordered with the
rest of the transaction. Pass `'*'` to remove every scope the principal holds in the tenant. See
[Revoking access](/sinval/concepts/tenancy-and-authorization/#revoking-access).

## sinval_scope_key

```sql
sinval_scope_key(scope_name text, params jsonb DEFAULT '{}') RETURNS text
```

Builds a scope key exactly as `contract.encodeScope` does in TypeScript: parameters sorted by name
and percent-encoded. Values may be strings, booleans, or integers up to 2⁵³ − 1; pass any other
number as a string.

```sql
SELECT sinval_scope_key('project', '{"projectId": "7c4a"}');  -- 'project:projectId=7c4a'
```

## sinval_epoch

```sql
sinval_epoch() RETURNS text
```

The `X-Sinval-Epoch` value for the calling transaction: its snapshot, plus its own transaction id
if it wrote anything. Call it last, inside the transaction that read the response's data. Returns
`NULL` under `READ COMMITTED`, and in the rare case the epoch would be longer than 2048
characters. See [Epochs](/sinval/concepts/epochs/).

## sinval_hint_on_change

```sql
sinval_hint_on_change(
  target         regclass,
  tenant_column  text,
  scope_name     text,
  param_columns  jsonb,     -- scope parameter -> column name
  event_type     text,
  entity_column  text DEFAULT NULL,
  notify_channel text DEFAULT NULL,
  trigger_name   text DEFAULT NULL
) RETURNS text
```

Creates a row trigger on `target` that emits a hint after every insert, update and delete, and
returns the trigger's name: `trigger_name`, or `sinval_` followed by the event type with characters
other than letters, digits and `_` replaced by `_` (so `task.changed` gives `sinval_task_changed`). An update that moves a row to another scope emits for both scopes; an
update that changes nothing emits nothing. See the
[costs of triggers](/sinval/guides/emitting-from-sql/#hints-without-touching-application-code-triggers).

## Tables

| Table                    | What it holds                                                            |
| :----------------------- | :----------------------------------------------------------------------- |
| `sinval_outbox`          | Hints and control rows, partitioned by transaction id (`txid xid8`)      |
| `sinval_meta`            | The relay's persisted snapshot and the oldest retained transaction id    |
| `sinval_txid_clock`      | Wall-clock time to transaction id, so retention can be set in time units |
| `sinval_contract_scopes` | Scope names and parameter names of the synced contract (empty: no check) |
| `sinval_contract_events` | Event types, their scope and `hasEntityId`, of the synced contract       |

The authorization function used by the standalone service's `sql` mode,
`sinval_allowed_scopes(tenant text, principal text, requested text[]) RETURNS text[]`, is yours to
define; see [Standalone service](/sinval/guides/standalone-service/#which-scopes-they-may-see).
