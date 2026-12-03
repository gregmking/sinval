---
title: Epochs
description: Keep an older response from overwriting newer data, with X-Sinval-Epoch.
---

Two responses for the same query can arrive out of order: a slow read that started before a write
can land after a fast read that started after it. Most of the time your cache's request
cancellation handles this. Where it can't (mutation responses written into the cache, transports
that can't be aborted), sinval can **fence** responses by epoch.

Epochs are optional. Without them everything else works; responses are just not fenced.

## What an epoch is

An epoch is the PostgreSQL snapshot a response was read at, sent in the `X-Sinval-Epoch` header:

```text
X-Sinval-Epoch: e1:756:760:757,758
```

It describes exactly which committed transactions the response reflects. If the transaction also
wrote, its own txid is included, so a mutation's response counts as newer than reads that don't
include the mutation.

Epochs compare by visible sets, not by number:

| Result       | Meaning                                         | What the cache does                            |
| :----------- | :---------------------------------------------- | :--------------------------------------------- |
| `newer`      | It saw everything the cached data saw, and more | Accept                                         |
| `equal`      | Same transactions                               | Accept                                         |
| `older`      | The cached data already reflects all of it      | Drop the response                              |
| `concurrent` | Each saw a transaction the other didn't         | Keep it out and refetch (a new read sees both) |

A response without an epoch is accepted and clears the cached epoch. So the cached epoch only moves
forward, and cached data never goes back to an older database state, whatever order responses
arrive in.

## Producing epochs on the server

An epoch is only exact if the snapshot is fixed for the whole transaction, so the read must run
under `REPEATABLE READ` or `SERIALIZABLE`. Under `READ COMMITTED`, every statement sees a different
snapshot, and the functions below return no epoch (`null`, with `reason: 'read_committed'` in
TypeScript): send no header then.

**TypeScript:**

```ts
import { readSinvalEpoch } from '@sinvaljs/pg';
import { setSinvalEpoch } from '@sinvaljs/fastify';

const client = await pool.connect();
try {
  await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
  const { rows } = await client.query('SELECT id, title, done FROM tasks WHERE project_id = $1', [
    projectId,
  ]);
  const { epoch } = await readSinvalEpoch(client); // last, inside the transaction; null if none
  await client.query('COMMIT');
  return setSinvalEpoch(reply, epoch).send(rows); // also exposes the header to cross-origin fetch
} catch (err) {
  await client.query('ROLLBACK');
  throw err;
} finally {
  client.release();
}
```

On the Web `Response` API, `applySinvalEpochHeader(headers, epoch)` from `@sinvaljs/server` does
the same.

**SQL, any language:**

```sql
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT id, title, done FROM tasks WHERE project_id = $1;
SELECT sinval_epoch();  -- send as X-Sinval-Epoch
COMMIT;
```

Browsers only expose `X-Sinval-Epoch` to cross-origin JavaScript if it is listed in
`Access-Control-Expose-Headers`.

### The cost

`REPEATABLE READ` reads are cheap. Writes are where it costs: two transactions that update the
same row under `REPEATABLE READ` can't both commit, and the second gets a serialization failure
that your code must retry. If that matters for a route, leave its responses unfenced.

## Using epochs in the browser

Each adapter takes `{ data, epoch }` from your fetcher:

```ts
// TanStack Query
queryFn: bridge.queryFn(async () => {
  const res = await fetch(`/projects/${projectId}/tasks`);
  return { data: await res.json(), epoch: res.headers.get('x-sinval-epoch') };
}),
```

- TanStack Query: `bridge.queryFn` and `bridge.setQueryData(key, data, epoch)`. See
  [TanStack Query](/sinval/guides/tanstack-query/).
- SWR: `bridge.fetcher`. See [SWR](/sinval/guides/swr/).
- Anything else: `EpochGuard` from `@sinvaljs/client`. See [Other caches](/sinval/guides/other-caches/).
- RTK Query has no place for it; see [RTK Query](/sinval/guides/rtk-query/).

Epochs also make the [fresh-connection catch-up](/sinval/concepts/delivery-and-resume/#fresh-connections)
cheaper: a query whose data is known to be at least as new as the connection's start is not
refetched.

The full reasoning, including how snapshots are compared, is in
[ADR-005](https://github.com/gregmking/sinval/blob/main/docs/adr/005-tanstack-query-coalescing-jitter-and-epoch-fencing.md).
