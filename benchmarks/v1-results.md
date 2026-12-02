# sinval v1 benchmark results

How these were measured, and what they do and do not mean, is in
[ADR-008](../docs/adr/008-falsifiable-verification-and-benchmarks.md). In short: one machine, one
run, latency from `COMMIT` acknowledged to the SSE frame parsed by a client, every client's copy
of every hint counted. They show the **shape** of each trade-off. They are not a capacity figure
for your deployment.

Reproduce with `pnpm bench` (set `SINVAL_TEST_DATABASE_URL` and `SINVAL_TEST_REDIS_URL`, or let it
start an embedded PostgreSQL and the Redis stand-in). The raw records are in
[`results/`](results/).

## Run: local development machine (2026-12-02)

[`results/local-win-arm64-2026-12-02.json`](results/local-win-arm64-2026-12-02.json)

|            |                                                                                        |
| :--------- | :------------------------------------------------------------------------------------- |
| Machine    | Windows 11 on ARM, Snapdragon X2 Elite (12 cores), 32 GiB                              |
| PostgreSQL | 17.12, embedded, **x64 binaries under Windows' x64 emulation** (no native ARM64 build) |
| Redis      | **in-process stand-in** (speaks the stream commands over TCP; not Redis)               |
| Node.js    | 26.13.1                                                                                |
| Clients    | 4 SSE clients over HTTP on localhost                                                   |

Emulated PostgreSQL and a stand-in Redis make absolute numbers here pessimistic for PostgreSQL
and optimistic for Redis. The GitHub Actions run (`bench.yml`: Linux, native PostgreSQL 17,
Valkey 8) is the one to quote; its record is added to `results/` when the workflow runs.

### 1. Wakeup: `poll` (default) vs `notify`

Relay defaults: poll 25 ms when busy, backing off to 250 ms when idle.

| Mode   | Pattern                         |     p50 |     p95 |     p99 |     max | Commits/s sustained | Lost |
| :----- | :------------------------------ | ------: | ------: | ------: | ------: | ------------------: | ---: |
| poll   | sparse (1 writer, every 100 ms) | 47.4 ms | 70.9 ms | 85.4 ms | 85.6 ms |                 n/a |    0 |
| poll   | busy (8 writers, 2,000 hints)   | 19.2 ms | 41.5 ms | 52.4 ms | 55.2 ms |           **7,719** |    0 |
| notify | sparse                          |  4.6 ms |  6.7 ms |  7.6 ms |  8.2 ms |                 n/a |    0 |
| notify | busy                            |  2.8 ms |  4.3 ms |  6.5 ms | 29.1 ms |           **5,470** |    0 |

Idle relay cost: 3.8 queries/s in both modes (one snapshot check per 250 ms poll, plus a
`leader_snapshot` write at most every 10 s).

- `notify` cuts latency by roughly 10x: the relay wakes on commit instead of on its next poll.
- `notify` also cut the writers' sustained commit rate by about 30% (5,470/s vs 7,719/s). Every
  committing transaction that called `pg_notify` serializes on PostgreSQL's notification queue
  lock at commit. That is the reason `poll` is the default (ADR-002); this run shows the cost on
  this machine.
- `notify` does not reduce idle cost: the relay still polls at its idle interval as a fallback.

### 2. Fan-out: one process vs two pods through Redis

Both use `poll`. `single`: relay and hub in one process, 4 clients. `redis`: two pods, the
leader publishing to the stream, each pod reading it, 2 clients per pod.

| Topology | Pattern |     p50 |     p95 |      p99 |      max | Commits/s | Lost |
| :------- | :------ | ------: | ------: | -------: | -------: | --------: | ---: |
| single   | sparse  | 42.9 ms | 66.2 ms |  69.9 ms |  70.0 ms |       n/a |    0 |
| single   | busy    | 17.6 ms | 32.4 ms |  37.3 ms |  39.1 ms |     7,892 |    0 |
| redis    | sparse  | 39.5 ms | 69.3 ms | 245.9 ms | 246.2 ms |       n/a |    0 |
| redis    | busy    | 21.5 ms | 39.6 ms |  47.8 ms |  49.6 ms |     7,915 |    0 |

- Under load, the stream hop added 4 ms at p50, 7 ms at p95 and 10 ms at p99 in this run. In
  both topologies latency is dominated by the relay's poll interval.
- The sparse `redis` p99 (246 ms) is the top 4 of 400 samples; the cause was not investigated.
  Tails moved between runs on this machine: an earlier run of the same harness put the
  single-process `poll` sparse p99 at 257 ms. Treat one run's tail as noise until the CI run
  confirms or refutes it.
- Idle Redis traffic: 0.2 entries/s (merged empty ticks, at most one per second, and only when
  the database snapshot actually moved).

### 3. Retention: dropping partitions vs `DELETE`

60,000 outbox rows written by 1,500 transactions (40 rows each), `txidSpan` 200. The same rows go
into an unpartitioned copy with the same index. Then everything older than the current snapshot
is removed: by `pruneExpiredPartitions` (detach and drop) on the outbox, and by `DELETE` on the
copy.

|                      |                   Partitioned outbox (drop) |             Plain table (`DELETE`) |
| :------------------- | ------------------------------------------: | ---------------------------------: |
| Bytes before         | 13.7 MB (56 partitions, incl. empty runway) |                             9.8 MB |
| Bytes right after    |                                  **1.2 MB** |             **9.8 MB** (unchanged) |
| Dead tuples left     |             none (whole partitions dropped) |                         **60,000** |
| Time                 |              176 ms (16 partitions dropped) |    25 ms `DELETE` + 79 ms `VACUUM` |
| Bytes after `VACUUM` |                                         n/a | 4.2 MB (the index keeps its pages) |

`DELETE` is faster here on a small table, but leaves every deleted row as a dead tuple until
`VACUUM` reaches it, and the space is not returned to the operating system. Dropping partitions
leaves nothing behind for `VACUUM` and returns the space at once (ADR-003). The partitioned
version is larger before cleanup because it keeps empty runway partitions ahead of the current
transaction id (ADR-003).

### 4. Write-storm coalescing (deterministic)

This one is not timed. `packages/verify/src/client-burst.test.ts` replays a write burst on a
virtual clock with seeded randomness, so its numbers are the same on every machine:

- 500 rows written over 1 s, seen by 100 viewers with 3 queries each, cost **1,128 refetches**
  (bound 2,400; without coalescing it would be 150,000), at most 5 per query (bound 8).
- The busiest 10 ms holds 27 refetches, against 300 with coalescing but no jitter.

## Limitations

- One machine per run, and shared CI hardware for the published run. Expect run-to-run variance,
  especially in tails.
- Clients, writers, relay, hubs and (locally) Redis share one Node.js process and one machine,
  so they compete for CPU. Latency under load includes that contention.
- No network between components: everything is on localhost.
- The fan-out benchmark uses two pods. It shows the cost of the stream hop, not how far the
  design scales out; each pod reads the whole stream, so Redis read load grows with the number
  of pods.
