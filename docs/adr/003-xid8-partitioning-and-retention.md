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
2. **No `DEFAULT` partition:**
   - The partition manager pre-creates ahead-of-time partitions covering `[lo, lo + span)` (default
     `txidSpan = 1_000_000`, configurable smaller for tests) and tops up the runway whenever
     `pg_current_xact_id()` crosses 50% of the active partition.
   - Missing runway emits a structured warning/metric so operators catch maintenance failures early
     rather than silently growing a `DEFAULT` partition.
3. **Safe detach protocol & exact expiry horizon (`sinval_meta.min_retained_txid`):**
   - A partition `[lo, hi)` is eligible for cleanup only when **both**
     `hi < pg_snapshot_xmin(cur)` **and** `hi < pg_snapshot_xmin(leader_snapshot)` (plus a
     configurable minimum retained XID window for disconnected clients to catch up).
   - Before detaching, the maintainer updates `sinval_meta.min_retained_txid = GREATEST(min_retained_txid, hi)`.
   - Detach runs `SET LOCAL lock_timeout = '2s'; ALTER TABLE sinval_outbox DETACH PARTITION <child> CONCURRENTLY;`,
     followed by `DROP TABLE <child>`.
   - On client reconnect, if `clientCursor.xmin < sinval_meta.min_retained_txid`, the server knows
     deterministically that the client fell behind retention and emits `resync_required`.

## Consequences

- Retention cleanup never requires an `ACCESS EXCLUSIVE` lock on `sinval_outbox` and never creates
  dead-tuple vacuum churn.
- Replay horizon checks are a single `xid8` comparison instead of heuristic timestamp math.
- Operators must keep the partition maintainer scheduled (or run it inside the relay leader loop,
  which `@sinval/pg` does automatically by default).
