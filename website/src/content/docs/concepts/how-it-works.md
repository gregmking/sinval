---
title: How it works
description: The path of a hint from your transaction to a browser's cache.
---

```text
 your transaction        PostgreSQL          relay (one leader)      every instance        browser
┌──────────────────┐   ┌────────────┐      ┌────────────────┐      ┌──────────────┐     ┌──────────────┐
│ write rows       │──►│ outbox     │─────►│ snapshot diff  │─────►│ SSE hub      │────►│ cache        │
│ + emit a hint    │   │ (xid8      │      │ (poll/notify)  │  │   │ authorize,   │     │ adapter:     │
└──────────────────┘   │ partitions)│      └────────────────┘  │   │ filter       │     │ coalesce,    │
                       └────────────┘                          │   └──────────────┘     │ refetch      │
                                         optional: Redis/Valkey └──► XREAD on every     └──────────────┘
                                                                     instance
```

## 1. Emit

Your code writes a hint to the outbox table **inside the same transaction** as the data change,
with `emitHint` in TypeScript or `sinval_emit_hint(...)` in SQL. If the transaction rolls back, so
does the hint. If it commits, the hint will be delivered, even if the server crashes right after.

A hint names a tenant, a [scope](/sinval/concepts/contracts-and-scopes/) (a project, a workspace,
a run), an event type, and optionally an entity id. It never carries row data.

## 2. Relay

One relay reads newly committed hints. Every server instance can run one; a PostgreSQL advisory
lock elects a single leader, and the others take over if it dies.

On each tick the relay takes a snapshot (`pg_current_snapshot()`) and reads the outbox rows that
were invisible in the previous snapshot and are visible in this one. Each committed row makes that
transition exactly once, so it is read exactly once, whatever order transactions commit in. State
is bounded by the number of transactions in progress, not by the number of rows.

The relay polls every 25 ms while hints are flowing and backs off to 250 ms when idle.
`wakeup: 'notify'` adds a `pg_notify` doorbell for lower latency, at a cost described in
[Deployment](/sinval/operations/deployment/#wakeups-poll-or-notify).

## 3. Fan out (optional)

With one server instance, the relay hands each tick straight to the hub. With several, the leader
publishes each tick to a Redis or Valkey stream and every instance reads all of it. Redis is a fast
path only: an instance that notices a gap reads the missing range from PostgreSQL. See
[Scaling out](/sinval/guides/scaling-out/).

## 4. Deliver

The hub holds the open SSE connections. When a browser connects, the hub asks your code which of
the requested scopes the user may see, and refuses the whole connection if any is denied. It then
filters every hint by tenant and scope before writing it. See
[Tenancy and authorization](/sinval/concepts/tenancy-and-authorization/).

Each frame carries a resume cursor (a PostgreSQL snapshot) as its SSE `id`. A browser that
reconnects sends it back as `Last-Event-ID` and gets exactly what it missed. See
[Delivery and resume](/sinval/concepts/delivery-and-resume/).

## 5. Refetch

In the browser, your cache adapter matches each hint to the queries that depend on its scope (and
optionally its event type or entity), merges hints over a short window, and delays each refetch by
a random amount per browser. A burst of writes costs each viewer a few refetches, and many viewers
don't hit your API in the same millisecond.

The refetch goes through your normal API. Optionally, each response carries an
[epoch](/sinval/concepts/epochs/) so an older response can never overwrite newer data.

## Retention

The outbox is partitioned by transaction-id range. The relay creates partitions ahead of time and
drops expired ones whole (by default after one hour), so retention never leaves dead tuples for
`VACUUM` and never blocks writers. A browser that was away longer than retention gets one
`resync_required` event and refetches everything it shows.
