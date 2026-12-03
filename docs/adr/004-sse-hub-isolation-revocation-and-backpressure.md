# ADR-004: SSE Hub: Tenant Isolation, Bounded Revocation, Replay Hand-off, and Backpressure

- **Status:** Accepted
- **Date:** 2026-12-02

## Context

Milestone 1 produces a gap-free stream of outbox rows (ADR-002) with a bounded replay horizon
(ADR-003). Milestone 2 serves that stream to browsers: many long-lived SSE connections per process,
each belonging to one authenticated principal in one tenant and subscribed to a set of scopes.

The hub sits on the trust boundary. Its inputs are:

- **Trusted:** outbox rows from the relay, and the principal your auth layer derived from the
  request (`getPrincipal`).
- **Untrusted:** the requested scope keys and `Last-Event-ID`. A client can ask for any scope and
  can present any syntactically valid cursor, including one it never received.

The properties the hub must hold, and the Milestone 2 gate that checks them against real PostgreSQL
over HTTP, once through each adapter (`packages/verify/src/hub.integration.test.ts`):

- **I-3, isolation:** a connection never receives a hint from another tenant or from a scope it is
  not authorized for, live or in replay, even when two tenants use the same scope key.
- **I-4, revocation:** once a transaction that removes access and emits `sinval.revoked` commits,
  the connection receives no hint for that scope from any transaction that commits after it, and is
  told so (`sinval.revoked`) within one relay tick.
- **I-5, resume:** reconnecting with `Last-Event-ID` replays exactly the hints the client missed for
  its scopes. A cursor older than retention gets a single `resync_required`, after which live
  delivery continues.

## Decision

### 1. Filter at write time, per tenant

The hub indexes subscribers by `(tenantId, scopeKey)` and by `(tenantId, principalId)`. A row is
matched only through its own `tenant_id`, so scope keys are tenant-relative: `workspace:workspaceId=1`
in tenant A and in tenant B are unrelated. Filtering happens when frames are written, for live
pages and replay pages alike. Replay reads `(cursor, cur]` and drops every row outside the
connection's tenant and current scopes, so a forged cursor can only make a client re-read hints it
is entitled to. Control rows (`sinval.*`) are never written as hints: the relay sends them
separately, and `deliverPage` and `formatSseFrame` both refuse them as a second line of defence.

### 2. All-or-nothing authorization, after registration

`connect()` validates the request (1 to 64 non-empty scope keys, at most 512 characters each, no
`*`), decodes `Last-Event-ID`, then calls `authorizeScopes(principal, scopes)`. If any requested
scope is denied the whole connection is refused (HTTP 403, without saying which scope), so a
client never silently runs with less than it asked for.

The connection is **registered before** `authorizeScopes` runs, buffering every tick it sees. That
closes the race between authorization and revocation: authorization reads committed state at some
instant `t`. A revocation that committed before `t` is reflected in that read and denies the
connection. One that commits after `t` is not in the read, but it reaches the hub in a tick that
arrives after registration, so the connection has buffered it and applies it before writing
anything. The gate holds authorization open while a revocation commits and checks that the
connection is closed on start with no hint written.

### 3. Revocation is a control event, applied before the hints of its tick

An application revokes access in the same transaction that changes membership:
`emitRevocation(tx, { tenantId, principalId, scopeKey })`, with `scopeKey: '*'`
(`SINVAL_ALL_SCOPES`) to revoke everything. The row's `entity_id` is the principal id. Because the
revocation and the membership change commit atomically, a rolled-back change revokes nothing.

The subtle case is ordering inside one tick. Ticks contain rows ordered by `txid`, and `txid`
order is start order, not commit order. A transaction T1 can start first (lower `txid`), emit a
hint for a scope, and commit **after** the revocation. Both rows then become visible in the same
tick with T1's hint ordered first, so applying rows in `txid` order would deliver a hint that
committed after access was revoked. So the relay sends a tick's `control` rows **before** its hint
pages, and the hub applies them to every subscriber (pending, replaying, and live) at once.

Applying revocations first also drops hints in the same tick that committed **before** the
revocation. That is deliberate: the hub cannot tell commit order apart within a tick, the hints
carry no data, and the client has just been told to stop using the scope. Hints from earlier ticks
were delivered while access was valid, and no hint that commits after the revocation can appear in
an earlier tick, because any snapshot that sees it also sees the revocation.

Revoking a subset of scopes sends `event: sinval.revoked` with those scopes and keeps the stream
open. Revoking the last scope sends the frame and closes the stream. Revocations are idempotent,
and a revocation for a scope the connection does not hold is ignored. A spurious revocation (one
emitted while membership actually remains) fails safe: the connection loses the scope until it
reconnects and is authorized again.

### 4. Replay hand-off without gaps or duplicates

For a connection that resumes from cursor `from`:

1. Register (live ticks are buffered).
2. Authorize.
3. Take `cur = pg_current_snapshot()`.
4. Replay `(from, cur]` at that snapshot: first its control rows, so revocations committed while
   the client was away apply before any replayed hint, then its hint rows, filtered by tenant and
   scope and framed with the per-frame cursor rule (ADR-002 §4). The replay ends with a heartbeat
   carrying `id: cur`, or with `resync_required` if the cursor is past retention (ADR-002 §5).
5. Drain the buffered ticks **synchronously**, skipping any row already visible in `cur`, then mark
   the connection live. No tick can interleave between the drain and going live.

A fresh connection (no `Last-Event-ID`) skips step 4 and receives a heartbeat with `id: cur` as its
starting cursor. A semaphore (`maxConcurrentReplays`, default 8) bounds concurrent replays so a
reconnect storm cannot exhaust the pool.

### 5. Per-connection cursors

Each connection tracks the snapshot it has fully covered. Hint frames follow the per-frame cursor
rule against that snapshot. A connection with no hints in a tick advances silently, and the next
periodic heartbeat (`heartbeatMs`, default 15 s) carries its new `id`. The client's
`Last-Event-ID` therefore never points past a hint it has not received.

### 6. Bounded memory: evict instead of buffer

- **Slow consumers:** after each write the hub checks the sink's buffered bytes (for Node streams,
  `writableLength`). Above `highWaterBytes` (default 1 MiB) the connection is closed with
  `evicted_slow_consumer`.
- **Start-up backlog:** a connection that buffers more than `maxBufferedTicks` (default 5000) live
  ticks while it is authorizing or replaying is closed with `evicted_replay_backlog`.

Either way the client reconnects with its `Last-Event-ID` and catches up through replay. The gate
evicts a connection whose client has read only a prefix of the stream and checks that resuming
from the last `id` in that prefix loses nothing. Through the web handler it also stops reading a
real response body, so the eviction rests on the handler's own count of unread bytes rather than
on a test sink.

### 7. HTTP adapters

`@sinvaljs/fastify` maps errors to 401 (no principal), 400 (bad scopes or cursor) and 403 (denied),
then hijacks the reply. It keeps headers set by earlier hooks (CORS), adds the SSE headers
(including `x-accel-buffering: no`), sends `retry:`, and closes the hub connection when the socket
closes. `Last-Event-ID` is read from the header, or from a `lastEventId` query parameter because
`EventSource` cannot set headers on its first request.

`createSinvalHandler` (`@sinvaljs/server`) does the same for Web `Request`/`Response` runtimes
(Hono, Next.js route handlers, Bun, Deno, Node through an adapter), plus 405 for non-GET. Its body
is a pull-driven `ReadableStream` with a high-water mark of one chunk, so unread bytes accumulate
in the handler's own queue, where `bufferedBytes` reports them exactly and eviction (§6) works as
it does with Node's `writableLength`.

**Closing.** Both adapters distinguish who ended the connection:

- **The hub** (revocation, eviction, shutdown): stop accepting writes, deliver what is already
  queued, then end the stream. A revocation's final `sinval.revoked` frame is the point of the
  close, so dropping the queue would turn an explicit revocation into a bare disconnect, which the
  client would only understand after reconnecting and getting a 403. Fastify gets this from
  `res.end()`.
- **The client** (abort, cancel): nothing more can be delivered, so the queue is dropped.

The web handler originally dropped the queue in both cases. Running the gate through it found
this: the I-4 authorization-race test received the 200 and the close, but not the `revoked` frame.
A unit test pins it: a lagging reader receives every queued hint and then `revoked`.

### 8. `X-Sinval-Epoch` is deferred to Milestone 3

The original plan stamped responses with a write "epoch" so a client could ignore hints older than
data it had already fetched. Using the writer's `txid` as that epoch reintroduces the bug the
snapshot-diff design removes: `txid` order is not commit order, so "hint `txid` ≤ epoch" does not
imply the hint's change was visible to the read. A correct epoch has to be a snapshot comparison,
and its only consumer is the client cache. It moves to Milestone 3 with `@sinvaljs/client`.

_Update (Milestone 3):_ implemented as a snapshot-based epoch in
[ADR-005](005-tanstack-query-coalescing-jitter-and-epoch-fencing.md) §3–4.

## Consequences

- The gate covers I-3 (concurrent two-tenant writes on the same scope key, plus 401/400/403),
  I-4 (a same-tick revocation with inverted commit order, partial and full revocation, and the
  authorization race), I-5 (exact replay, and retention loss leading to one `resync_required` and
  then live delivery), slow-consumer eviction with lossless resume, and an HTTP chaos run with
  random disconnects and rolled-back writers. Disabling live revocation makes both I-4 tests fail.
- Revocation latency is one relay tick (poll interval plus query time) plus fan-out. The gate
  checks the `revoked` frame arrives within 1 s of the tick that carries it.
- Within a single tick, hints for a scope revoked in that tick are dropped even if they committed
  first. This is the price of applying revocations before hints.
- The hub is single-process: it is fed by the relay leader in the same process, and a relay that
  does not hold the advisory lock delivers nothing. Serving SSE from several processes (fan-out
  from one leader to many hubs) is Milestone 4.

  _Update (Milestone 4):_ ADR-006 adds that fan-out. The leader publishes its ticks to a
  Redis/Valkey stream and every pod's hub reads it. The hub also now checks that ticks arrive
  contiguously and sends `resync_required` (reason `broker_gap`) instead of moving a cursor
  over a gap.

- `authorizeScopes` must read committed state from the same database as the outbox. A cache or a
  replica that lags can admit a connection after its revocation has already gone past.
