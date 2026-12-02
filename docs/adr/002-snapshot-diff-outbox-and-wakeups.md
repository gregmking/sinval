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
SELECT txid, seq, tenant_id, scope_key, event_type, entity_id
FROM sinval_outbox
WHERE txid >= pg_snapshot_xmin($1::pg_snapshot)
  AND txid <  pg_snapshot_xmax($2::pg_snapshot)
  AND NOT pg_visible_in_snapshot(txid, $1::pg_snapshot)
  AND     pg_visible_in_snapshot(txid, $2::pg_snapshot)
ORDER BY txid ASC, seq ASC;
```

Properties:

- Every committed row transitions from invisible to visible across **exact one** `(prev, cur)` tick.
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

### 4. Dedicated Session Connection for PgBouncer Compatibility

Session-scoped advisory locks (`pg_try_advisory_lock`) and `LISTEN` break under PgBouncer
transaction pooling. `@sinval/pg` accepts a pooled `QueryExecutor` for application `emit(tx)` calls
and a separate dedicated session-mode `relayClient` / `relayConnectionString` for the relay loop.

## Consequences

- Eliminates speculative dedup buffers, dual strict/speculative modes, and cluster-wide `xmin`
  memory stalls in one simpler mechanism.
- Client `Last-Event-ID` headers are slightly larger than a single integer (typically 20–120 bytes;
  hard-capped at 2 KB via `v1x` fallback).
- Formal safety of the snapshot-diff tick, reconnect, `v1x` fallback, and retention interaction is
  checked in `spec/sinval.tla`.
