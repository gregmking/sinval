---
title: Deployment checklist
description: What to get right before running sinval in production.
sidebar:
  label: Deployment
---

## Schema and upgrades

- Install the outbox, partitions and SQL functions with `ensureSinvalSchema(pool)` at startup, or
  `sinval schema ensure` from your migrations. Both are idempotent and safe to run on every deploy.
- After upgrading `@sinvaljs/*`, run it again so the SQL functions match the packages. The
  standalone service does this on start unless it is read-only.
- All `@sinvaljs/*` packages share one version. Upgrade them together.

## Roles and permissions

Use separate roles for separate jobs:

| Who                                                | Needs                                                                                                        |
| :------------------------------------------------- | :----------------------------------------------------------------------------------------------------------- |
| Your application's writes                          | `INSERT` on `sinval_outbox`, `EXECUTE` on the functions; `SELECT` on the contract tables if synced           |
| The relay and the hub                              | Read the outbox and `sinval_meta`, update `sinval_meta`; partition maintenance needs ownership of the outbox |
| `authorizeScopes` / the SQL authorization function | Only what deciding membership needs                                                                          |

With row-level security, connect the application pool as a role that is neither a superuser nor
`BYPASSRLS`; `assertNonBypassRlsRole(pool)` checks this at startup.

## Connections

- **The relay needs a session-mode connection.** It holds an advisory lock and, with `notify`,
  a `LISTEN`; both break behind PgBouncer in transaction-pooling mode. Connect it directly or
  through a session-mode pool. Give it a `connect` factory so it reconnects on its own.
- **The hub's executor** (for replays) can be your ordinary pool. At most 8 replays run at once
  (`maxConcurrentReplays`).
- **Emits** use whatever connection your transaction uses, pooled or not.

## Wakeups: poll or notify

| Mode             | Latency (p50, sparse writes) | Cost                                        |
| :--------------- | :--------------------------- | :------------------------------------------ |
| `poll` (default) | about 33 ms                  | About 4 small queries per second while idle |
| `notify`         | about 2 ms                   | A `pg_notify` per emitting transaction      |

`notify` makes every committing transaction that called `pg_notify` queue on one global lock in
PostgreSQL, which can limit write throughput under heavy concurrent writes. That's why it is
opt-in. To use it, set `wakeup: 'notify'` on the relay and pass the channel when emitting
(`notify_channel => 'sinval_wake'` in SQL; `emitHint(tx, contract, event, input, { wakeup: 'notify' })`
in TypeScript). See
[ADR-002](https://github.com/gregmking/sinval/blob/main/docs/adr/002-snapshot-diff-outbox-and-wakeups.md).

## Retention and partitions

- `retainForMs` (default one hour) is how long a disconnected browser can resume exactly. Longer
  retention keeps more outbox rows; shorter means more `resync_required` refetches after laptops
  wake up.
- The relay creates partitions ahead of time and drops expired ones every minute
  (`maintenanceIntervalMs`). If you turn maintenance off, or run every instance read-only, run
  `sinval schema ensure` on a schedule: **if partitions run out, every emit fails, and so does the
  transaction that called it.** Watch `sinval_partition_runway_txids`.
- Dropping whole partitions leaves no dead tuples, so the outbox needs no special `VACUUM` tuning.

## Proxies and load balancers

- Turn off response buffering for the SSE route. The handlers send `x-accel-buffering: no` for
  nginx; other proxies need their own setting.
- Set idle timeouts longer than the 15-second heartbeat.
- HTTP/2 lets a browser hold many streams to one origin. Over HTTP/1.1, browsers allow 6
  connections per host, so use one `SinvalEventSource` per page with all its scopes, and change
  them with `setScopes` rather than opening more.
- Sticky sessions are not needed. Any instance can serve any reconnect.

## Several instances

Use Redis or Valkey fan-out ([Scaling out](/sinval/guides/scaling-out/)). Without it, each instance
only delivers the hints its own relay reads, and only the leader reads any.

## Deploys and shutdown

Close the hub before the HTTP server on `SIGTERM`, so open streams end promptly and browsers
reconnect to another instance, resuming from their cursor. A rolling deploy then loses nothing;
browsers just reconnect.
