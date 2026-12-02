# ADR-002: Snapshot-Diff Outbox (`pg_snapshot` + `xid8`), Cursors, Wakeups, and Pooler Safety

- **Status:** Accepted
- **Date:** 2026-12-02

## Context

Transactional outbox pollers that track a `BIGSERIAL` or `IDENTITY` sequence (`WHERE seq > $last`)
drop events under concurrent writes: transaction $T_1$ can allocate `seq = 100` and commit after
$T_2$ allocates `seq = 101` and commits. A reader scanning in between sees `101`, advances `$last`,
and never revisits `100` once $T_1$ commits (Sequin; `event-driven.io`).

An intermediate fix—dispatching committed rows `>= xmin` speculatively while tracking an in-memory
deduplication set—still has two weaknesses:

1. If SSE `Last-Event-ID` encodes the last dispatched `seq`, a client that disconnects and
   reconnects before an older transaction commits resumes past that transaction and misses it.
2. Because `pg_snapshot_xmin` spans the whole cluster, a long-running write transaction elsewhere in
   PostgreSQL stalls `xmin` and causes an unbounded row-level dedup set to grow without limit.

Separately, Recall.ai demonstrated that `LISTEN/NOTIFY` acquires a global commit-time lock
(`NotifyQueueLock`) that serializes concurrent writers under heavy write load (PostgreSQL 19's
Commitfest #5912 reduces multi-listener wakeup cost, while maintainers kept the heavyweight commit
lock). DBOS (_"Postgres LISTEN/NOTIFY Can Actually Scale"_) showed `NOTIFY` still works well as a
lightweight doorbell under moderate or batched write rates.

## Decision

### 1. PgQ-Style Snapshot-Diff Ticks

Every outbox row stores `txid xid8 NOT NULL DEFAULT pg_current_xact_id()` alongside `seq`. On each
relay tick, the relay captures `cur = pg_current_snapshot()` and queries rows visible in `cur` that
were **not** visible in `prev`:

```sql
SELECT o.txid, o.seq, o.tenant_id, o.scope_key, o.event_type, o.entity_id
FROM sinval_outbox o
WHERE txid >= pg_snapshot_xmin($1::pg_snapshot)
  AND txid <  pg_snapshot_xmax($2::pg_snapshot)
  AND NOT pg_visible_in_snapshot(txid, $1::pg_snapshot)
  AND     pg_visible_in_snapshot(txid, $2::pg_snapshot)
  AND (txid, seq) > ($3::xid8, $4::bigint)   -- keyset position, omitted on the first page
ORDER BY o.txid ASC, o.seq ASC
LIMIT $5;
```

The row set is fixed by `(prev, cur)`, so keyset pagination over `(txid, seq)` is stable: a tick
or replay is read in bounded pages (default 1,000 rows) and never loads an unbounded backlog into
memory. `ORDER BY` names the table columns, not the `::text` output aliases the driver reads;
ordering by the aliases sorts as text (`'10' < '9'`), disagrees with the numeric keyset
predicate, and skips rows (caught by the paging and I-1 integration tests).

Properties:

- Every committed row transitions from invisible to visible across **exactly one** `(prev, cur)` tick.
- Committed transactions `>= xmin` are dispatched immediately on the next tick without waiting for
  older concurrent transactions to finish.
- State size is bounded by the number of concurrent write transactions (`xip` list in `pg_snapshot`),
  not by the number of emitted rows. One long-running write transaction adds one entry to `xip`
  rather than stalling delivery or growing a row dedup table.

### 2. Wire Resume Cursor (`v1` Snapshot + `v1x` Bounded Fallback)

- Default wire cursor: `v1:<xmin>:<xmax>:<xip_list>` (exact serialized `pg_snapshot`). Reconnect
  replay runs the exact same snapshot-diff query from `clientSnap` to `curSnap`.
- Overflow fallback: if `xip_list` would push the cursor past a configured byte budget (default
  2,048 bytes), the server emits `v1x:<xmin>`. On reconnect, `v1x:<xmin>` replays all rows with
  `txid >= xmin AND pg_visible_in_snapshot(txid, curSnap)`—accepting a small set of harmless
  duplicate invalidation hints in exchange for strictly bounded HTTP header size.

### 3. Configurable Wakeup (`poll` Default, `notify` Opt-In)

- `wakeup: 'poll'` (default): adaptive polling (default 25ms active, backing off to 250ms idle).
  Acquires no commit-time `NotifyQueueLock`.
- `wakeup: 'notify'` (opt-in): `emit(tx)` additionally calls `pg_notify('sinval_wake', '')` as a
  zero-payload doorbell, paired with a fallback safety poll.

### 4. Per-Frame Cursor Rule

A tick (or replay) can carry many hints, sent as many SSE frames, and the connection can drop
between any two of them. The browser resumes from the `id` of the **last frame it received**, so:

- every hint frame of a page carries the subscriber's **previous** cursor;
- only the last frame of the tick's **final** page carries `cur` (an empty final page sends a
  heartbeat with `id: cur` so idle cursors still advance).

A drop mid-tick therefore replays the whole tick (at-least-once, harmless for invalidation). The
naive alternative, `cur` on every frame, silently loses the rest of the tick.
`hintFramesForPage` in `@sinvaljs/core` implements the rule. The relay's `onTick` pages carry
`final`, and a consumer must not advance a cursor to `curSnapshot` before the final page. Each tick
first delivers its control rows (`sinval.*`, kind `control`) and then its hint pages, so a consumer
can apply revocations before hints that the same tick orders earlier by `txid` (ADR-004 §3). The
TLA+ spec (`PodConsumeTickInterrupted`, `FrameRule`) and its fast-check mirror model the drop;
CI checks the safe rule exhaustively at small bounds and requires TLC to find the loss under the
naive rule (`spec/README.md` lists the bounds).

### 5. Retention Re-Check on Replay

Replay checks `clientCursor.xmin < min_retained_txid` **before and after** reading its pages.
Partition cleanup advances `min_retained_txid` before it detaches, so a cleanup that runs while a
replay is reading (and drops rows the replay had not reached) is always visible to the second check,
and the replay ends in `resync_required` instead of reporting a silently incomplete `complete`.
`streamReplayFromCursor` yields `page`* then exactly one of `complete` / `resync_required`;
callers advance the client's cursor only on `complete`. The relay applies the same re-check to
its own ticks.

### 6. Dedicated Session Connection, Reconnect, and Leadership

Session-scoped advisory locks (`pg_try_advisory_lock`) and `LISTEN` break under PgBouncer
transaction pooling. `@sinvaljs/pg` accepts a pooled `QueryExecutor` for application `emit(tx)` calls
and a separate dedicated session-mode connection for the relay: either a fixed `sessionClient` or a
`connect` factory.

The relay listens for the client's `error`/`end` events (an unhandled `error` would crash the
process) and treats admin/crash shutdown SQLSTATEs (`57P01`–`57P03`) as connection loss. On loss it
drops all session state: the advisory lock and `LISTEN` died with the session, so `isLeader`
becomes false at once, and the in-memory cursor is discarded. With a `connect` factory it
reconnects with backoff, re-acquires the lock, and resumes from the persisted `leader_snapshot`
(re-delivery, never a skip). With a fixed client it stops and reports through `onError` rather
than spinning on a dead socket.

## Consequences

- Eliminates speculative dedup buffers, dual strict/speculative modes, and cluster-wide `xmin`
  memory stalls in one simpler mechanism.
- Client `Last-Event-ID` headers are slightly larger than a single integer (typically 20–120 bytes;
  capped at 2 KB on output via the `v1x` fallback). Incoming cursors longer than 4 KB are rejected
  before parsing.
- Delivery is exactly-once while a connection stays up, and at-least-once across mid-tick drops,
  `v1x` fallback, and leader failover.
- Safety of the snapshot-diff tick, per-frame cursor rule, reconnect, `v1x` fallback, and retention
  interaction is model-checked in `spec/sinval.tla` (bounded by `StateConstraint`) and exercised
  against real PostgreSQL in `packages/verify`.
