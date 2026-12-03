---
title: Introduction
description: What sinval is, what problem it solves, and when to use it.
---

sinval tells browsers when the PostgreSQL rows they show have changed. When a transaction
commits, every browser watching the affected scope gets a small hint over Server-Sent Events,
such as "`task.changed` in project `7c4a…`", and refetches through your existing API.

The name comes from PostgreSQL's own shared invalidation queue
(`src/backend/storage/ipc/sinval.c`), which tells backends when their cached catalog entries are
stale.

## The problem

The usual way to push database changes to a browser is an outbox table polled with
`WHERE id > last_seen`. That loses rows. A sequence hands out ids when rows are inserted, but rows
become visible when their transactions commit, and those orders differ:

| Time | Transaction A        | Transaction B        | Reader                                       |
| :--- | :------------------- | :------------------- | :------------------------------------------- |
| 1    | inserts, gets id 100 |                      |                                              |
| 2    |                      | inserts, gets id 101 |                                              |
| 3    |                      | commits              |                                              |
| 4    |                      |                      | reads `id > 99`: sees 101, cursor is now 101 |
| 5    | commits              |                      |                                              |
| 6    |                      |                      | reads `id > 101`: row 100 is never read      |

sinval's relay compares PostgreSQL snapshots (`pg_current_snapshot()`) instead of ids. Every
committed row becomes visible between exactly one pair of consecutive snapshots, so it is read
exactly once, whatever order transactions commit in. The essay
[PostgreSQL commits out of order, and change feeds lose events](https://gregmking.com/writing/postgres-commits-out-of-order)
walks through it.

## What it is, and what it isn't

sinval is **contentless invalidation**. A hint says _what_ changed (a scope, an event type, at most
an entity id), never the new values. The browser refetches through your API, so:

- reads keep your API's authorization and PostgreSQL row-level security;
- there is no client-side database to sync, no second copy of your access rules, and no logical
  replication slot;
- a hint can't leak data, because it has none.

It is not a sync engine and doesn't give offline writes or conflict resolution. If your browser
needs the rows themselves pushed (a collaborative editor, a game), look at logical replication
tools instead. If it needs to know _when to refetch_ rows it already reads through an API, that is
sinval's job.

## What you need

- PostgreSQL 14 or later.
- For the TypeScript server packages: Node.js 22 or later. Other backends emit from SQL and run
  the [standalone service](/sinval/guides/standalone-service/).
- In the browser: TanStack Query (React, Vue, Svelte, Solid or Angular), RTK Query, SWR, or any
  cache you can tell to refetch.

All packages are ESM only. The API may change before 1.0; changes are listed in the
[releases](https://github.com/gregmking/sinval/releases).

## Where to go next

- [Installation](/sinval/installation/) lists the packages.
- The [Quick start](/sinval/quick-start/) builds a live task list in about five minutes.
- [How it works](/sinval/concepts/how-it-works/) explains the pipeline from commit to browser.
