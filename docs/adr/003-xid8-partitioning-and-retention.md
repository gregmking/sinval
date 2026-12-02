# ADR-003: `xid8`-Range Partitioning, Lock-Safe `DETACH CONCURRENTLY`, and Retention Horizon

- **Status:** Accepted
- **Date:** 2026-12-02

## Context

An outbox table with high insert volume quickly accumulates dead tuples and index bloat if rows are
`UPDATE`d or `DELETE`d individually. Partitioning allows $O(1)$ retention cleanup by dropping old
partitions, but time-based partitioning with a `DEFAULT` partition has three operational hazards:

1. **Write outage on detach:** PostgreSQL forbids `ALTER TABLE ... DETACH PARTITION ... CONCURRENTLY`
   when a `DEFAULT` partition exists. Falling back to non-concurrent `DETACH` or `DROP` takes an
   `ACCESS EXCLUSIVE` lock on the parent table; if any long-running transaction holds a lock on the
   parent, every concurrent `emit(tx)` queues behind the cleanup job.
2. **Default-partition maintenance failures:** Any row landing in a `DEFAULT` partition forces future
   `CREATE TABLE ... PARTITION OF` commands to scan it and fail if rows match the new range.
3. **Transaction-start timestamp skew:** `created_at DEFAULT now()` records the transaction's start
   time, so a long-running transaction can insert a row into an old time partition after cleanup has
   already selected that partition for drop.

## Decision

1. **Partition `sinval_outbox` by `xid8` range (`PARTITION BY RANGE (txid)`):**
   - Native PostgreSQL `xid8` btree ordering allows direct range bounds
     `FOR VALUES FROM ('<lo>'::xid8) TO ('<hi>'::xid8)`.
   - Snapshot-diff queries (`WHERE txid >= xmin AND txid < xmax`) prune old partitions automatically.
   - Because `txid` is strictly monotonic across the cluster, a partition with upper bound `hi` can
     never receive another insert once `hi < pg_snapshot_xmin(cur)`.
2. **No `DEFAULT` partition, and partitions are created without blocking writers:**
   - The partition manager keeps a contiguous runway of `aheadPartitions` partitions of
     `txidSpan` txids each (default `1_000_000`, configurable smaller for tests) above
     `pg_current_xact_id()`.
   - New partitions are created **standalone and then attached**:
     `CREATE TABLE child (LIKE sinval_outbox INCLUDING DEFAULTS); ALTER TABLE sinval_outbox ATTACH
PARTITION child FOR VALUES FROM (lo) TO (hi)`. `ATTACH` takes `SHARE UPDATE EXCLUSIVE` on the
     parent, which does not conflict with the `ROW EXCLUSIVE` lock that every open emitting
     transaction holds. `CREATE TABLE ... PARTITION OF` takes `ACCESS EXCLUSIVE`: it queues behind
     any long-running emitter, and every later `emit()` queues behind it, which is a write outage.
     (Measured on PostgreSQL 17; Invariant I-2 in `packages/verify` holds an emitting transaction
     open and requires headroom checks to finish in under the lock timeout.)
   - Both statements run in one implicit transaction with `SET LOCAL lock_timeout` (default 1s), so
     a timeout rolls back the standalone table too, and the range is reported in
     `skippedDueToLockTimeout` and retried on the next run.
   - The relay runs maintenance by default (`maintenanceIntervalMs`, default 60s; `null` disables
     it). Independently of the interval, it tops up as soon as half of the runway is used, so a
     write burst cannot outrun a long interval. A `runway_low` event fires when less than one span
     of runway remains. Without a default partition, running out of runway makes `emit()` (and so
     the caller's transaction) fail with `no partition of relation ... found for row`; the
     integration suite demonstrates both the failure and the automatic top-up.
3. **Safe detach protocol and exact expiry horizon (`sinval_meta.min_retained_txid`):**
   - A partition `[lo, hi)` is eligible for cleanup only when `hi` is at or below **all** of:
     `pg_snapshot_xmin(cur)`, `pg_snapshot_xmin(leader_snapshot)`, `safeCeiling - retainMinTxids`,
     and, with `retainForMs` (relay default 1 hour), the newest txid that a `sinval_txid_clock`
     sample recorded at least `retainForMs` ago. The clock table maps wall time to txids, so
     retention can be stated in time without trusting row timestamps; no old-enough sample means
     nothing is dropped.
   - Before detaching, the maintainer sets `min_retained_txid = GREATEST(min_retained_txid, hi)`
     (replay re-checks it after reading; ADR-002 §5).
   - Detach runs `ALTER TABLE sinval_outbox DETACH PARTITION child CONCURRENTLY` under session-level
     `lock_timeout` (default 1s) and `statement_timeout` (default 5s), then `DROP TABLE child`.
     `DETACH CONCURRENTLY` cannot run inside a transaction block, so these are plain session
     `SET`s, reset in a `finally`, not `SET LOCAL`.
   - `CONCURRENTLY` commits a first transaction that marks the partition **pending detach**, then
     waits for every transaction that might still see it. If that wait times out, the partition
     stays pending: a retried `CONCURRENTLY` fails with SQLSTATE 55000, only `DETACH ... FINALIZE`
     completes it, and PostgreSQL allows **one** pending detach per parent, so every other detach
     also fails until it is finalized. Cleanup therefore finalizes pending partitions first and
     stops at the first timeout (I-2 covers a timed-out detach, a rerun while still stalled, and
     finalization after the stall commits).
   - On client reconnect, if `clientCursor.xmin < min_retained_txid`, the server knows
     deterministically that the client fell behind retention and emits `resync_required`.

## Consequences

- Retention cleanup never requires an `ACCESS EXCLUSIVE` lock on `sinval_outbox` and never creates
  dead-tuple vacuum churn.
- Replay horizon checks are a single `xid8` comparison instead of heuristic timestamp math.
- Operators must keep partition maintenance running: the relay leader does it by default, and
  disabling it (`maintenanceIntervalMs: null`) makes scheduling `ensurePartitionHeadroom` and
  `pruneExpiredPartitions` the operator's job.
- Requires PostgreSQL 14+ (`DETACH ... CONCURRENTLY` / `FINALIZE`, `pg_inherits.inhdetachpending`).
  CI runs the integration suite on 14, 15, 16, and 17.
