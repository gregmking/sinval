# ADR-005: TanStack Query Integration: Coalescing, Jitter, and Narrowly Scoped Epoch Fencing

- **Status:** Accepted
- **Date:** 2026-12-02

## Context

Milestone 2 delivers contentless hints over SSE. Milestone 3 turns them into fresh data in a
TanStack Query cache, in the browser, without creating new problems:

1. **Transport.** The browser `EventSource` cannot send an `Authorization` header and gives no
   control over reconnects. Clients must resume from `Last-Event-ID` after every drop, refresh
   expired credentials, stop on a 403, and notice a half-open connection.
2. **Refetch amplification.** One write invalidates every viewer of a scope. A bulk import of 500
   rows must not become 500 refetches per viewer, and 100 viewers must not refetch in the same
   millisecond.
3. **Out-of-order responses.** TanStack Query already cancels an in-flight `queryFn` when a query
   is invalidated (if the `queryFn` passes `signal` to `fetch`). It does not order **mutation
   responses** written with `setQueryData` against refetches that were already in flight, nor
   transports that ignore abort signals. A slow refetch that read the database before a mutation
   committed can land after the mutation's response and overwrite it.

ADR-004 §8 deferred the original `X-Sinval-Epoch` design because it used transaction ids as
epochs, and txid order is start order, not commit order.

## Decision

### 1. `@sinvaljs/client`: a fetch-based SSE client

`SinvalEventSource` reads the stream with `fetch`, so it can send any header (re-evaluated on
every connect). It tracks `Last-Event-ID` exactly as the per-frame cursor rule requires
(ADR-002 §4) and resumes from it after every disconnect. Responses map to actions:

| Response                       | Action                                                                          |
| :----------------------------- | :------------------------------------------------------------------------------ |
| 200                            | Stream; reset backoff after the first frame.                                    |
| 401                            | `onUnauthorized()` to refresh credentials, reconnect at once (at most 3 times). |
| 403                            | Fail: the principal is not authorized for these scopes.                         |
| 400 while resuming             | The server refused our cursor: drop it, emit `resync` for every scope, restart. |
| 429, 5xx, network error        | Reconnect with decorrelated jitter.                                             |
| Silence > `heartbeatTimeoutMs` | Abort and reconnect (half-open connection).                                     |

A `revoked` frame removes those scopes from the subscription, so a reconnect does not ask for
them again and fail with 403. After the page has been hidden for `hiddenGraceMs` (default 5
minutes) the stream is closed; when the page is visible again it reconnects at once and replay
covers the gap. The `online` event also short-circuits a pending backoff.

**Reconnect backoff** uses decorrelated jitter: each delay is uniform in `[base, 3 × previous]`,
capped (default 1 s to 30 s; the server's `retry:` replaces the base). Clients that lost the same
server drift apart instead of reconnecting in waves.

### 2. Coalescing and refetch jitter

`SinvalQueryBridge` connects a source to a `QueryClient`. Queries declare their dependencies in
`meta` (`sinvalMeta({ scopes, entityId?, events? })`), and a hint invalidates the queries it
matches.

Hints go through `InvalidationCoalescer`: the first hint starts a timer for
`coalesceMs + uniform(0, jitterMs)` (defaults 150 ms and 300 ms), and every hint that arrives
before it fires is flushed with it, deduplicated, as one `invalidateQueries` call. Each affected
active query refetches once per flush. Hence:

- a burst lasting `D` ms costs each query at most `⌈D / coalesceMs⌉ + 1` refetches;
- no hint waits longer than `coalesceMs + jitterMs` before its refetch starts;
- the jitter is drawn per client, so viewers of the same write spread their refetches over
  `jitterMs` instead of all hitting the API at once. This is "full jitter" (a uniform delay),
  the right shape for spreading one event across many clients. Decorrelated jitter is for retries.

`resync` (retention loss, refused cursor) invalidates every query of the listed scopes through
the same coalescer. `revoked` resets those queries immediately (`resetQueries`, or `remove`, or a
callback), so data the user may no longer see does not stay on screen.

**Catch-up on a fresh connection.** A page loads data and opens the stream concurrently. A write
that commits after the data was read but before the stream's starting snapshot would be missed. When a
connection starts without a cursor, the bridge invalidates sinval queries unless their data is
known (by epoch, below) to be at least as new as the connection's starting snapshot. On first
load this can cost one extra fetch per query; resumed connections need no catch-up.

### 3. Epochs: what they are, exactly

An epoch is a PostgreSQL snapshot that describes exactly which committed transactions a response
reflects. `readSinvalEpoch(tx)` returns it, encoded `e1:<xmin>:<xmax>:<xip>` for the
`X-Sinval-Epoch` header:

- the transaction's snapshot, from `pg_current_snapshot()`;
- plus the transaction's own txid, if it wrote anything (`withVisibleTxid`). PostgreSQL reports a
  writer's own snapshot with its own txid as in progress, even as `xmax` itself (observed:
  txid 740 sees `740:740:`), yet the data it returns includes its writes. Without this step a
  mutation's response would compare as older than reads that do not include the mutation; the
  gate's negative control shows that exact regression.

An epoch is only exact if the snapshot is fixed for the whole transaction: `REPEATABLE READ` or
`SERIALIZABLE`. Under `READ COMMITTED` every statement takes a new snapshot, so
`readSinvalEpoch` returns `null` and the response is not fenced. A wrong epoch is worse than
none: too new lets a stale response win, too old lets a fresh one lose.

Epochs compare by the snapshot partial order (`compareSnapshots`): `older`, `equal`, `newer`, or
`concurrent` (each saw a transaction the other did not). Comparison goes through a canonical form
(`canonicalSnapshot`), because PostgreSQL can report the same visible set with different `xmin`
values, and a writer's `xmin` can be its own txid, which is not listed in `xip`. Exhaustive tests
over a small universe check the comparison against brute-force visible-set inclusion.

### 4. Fencing, and what it is for

`EpochFence` keeps the epoch of the data cached under each query. Incoming data with an epoch is:

- **accepted** if it is `equal` or `newer` (the cached epoch moves forward);
- **dropped** if it is `older` (the cache already reflects everything it does, and more);
- **kept out and refetched** if it is `concurrent`: neither side reflects the other's
  transactions, and a read that starts now sees both.

Unfenced data (no epoch) is accepted and clears the cached epoch. The cached epoch therefore only
moves forward, and with exact epochs cached data never regresses to an older database state,
whatever order responses arrive in.

Fencing is deliberately narrow. Use `bridge.queryFn(fetcher)` and `bridge.setQueryData(key, data,
epoch)` where responses can race: mutation responses written into the cache, and `queryFn`s
whose transport cannot be aborted. For ordinary reads, TanStack Query's cancellation already
covers the race, and no epoch is needed. `X-Sinval-Min-Epoch` (read-your-writes against read
replicas) is not implemented; it needs a replica-aware API layer, not a client change.

Browsers expose `X-Sinval-Epoch` to cross-origin JavaScript only if it is listed in
`Access-Control-Expose-Headers`. `setSinvalEpoch(reply, epoch)` in `@sinvaljs/fastify` sets both.

## Consequences

- **Gate I-6 (a)**, against real PostgreSQL (`client.integration.test.ts`): 30 concurrent
  `REPEATABLE READ` increments, 30 reads and 30 unrelated writers. For every pair of responses,
  epoch order agrees with value order (and at least one pair is concurrent). Over 50 random
  delivery orders the fenced cache never decreases and ends at the database's value. A negative
  control shows the raw writer snapshot letting a stale read overwrite a mutation response.
  `READ COMMITTED` yields no epoch.
- **Gate I-6 (b)** (`client-burst.test.ts`, deterministic): 500 rows over 1 s seen by 100 viewers
  with 3 queries each cost 1,128 refetches (bound 2,400; uncoalesced would be 150,000), at most 5
  per query (bound 8), and the busiest 10 ms holds 27 refetches against 300 without jitter.
- End to end over HTTP, viewers converge to the database under concurrent writes, mutation
  responses applied with `setQueryData`, and random reconnects; no viewer's list ever shrinks.
- Fenced writes cost `REPEATABLE READ`: concurrent writers to the same row get serialization
  failures (SQLSTATE 40001) and must retry.
- Epochs, like SSE cursors since Milestone 1, contain cluster-wide transaction ids. Sampling them
  over time reveals the database's overall write rate, across tenants. See SECURITY.md.
