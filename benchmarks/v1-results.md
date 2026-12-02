# sinval v1 benchmark results

How these were measured, and what they do and do not mean, is in
[ADR-008](../docs/adr/008-falsifiable-verification-and-benchmarks.md). In short: one machine, one
run, latency from `COMMIT` acknowledged to the SSE frame parsed by a client, every client's copy
of every hint counted. They show the **shape** of each trade-off. They are not a capacity figure
for your deployment.

Reproduce with `pnpm bench` (set `SINVAL_TEST_DATABASE_URL` and `SINVAL_TEST_REDIS_URL`, or let it
start an embedded PostgreSQL and the Redis stand-in). The raw records are in
[`results/`](results/).

## Run: GitHub Actions Linux runner (2026-12-02)

[`results/github-ubuntu-latest.json`](results/github-ubuntu-latest.json)

|            |                                                                   |
| :--------- | :---------------------------------------------------------------- |
| Machine    | `ubuntu-latest`, 4 x Intel Xeon Platinum 8370C @ 2.80 GHz, 16 GiB |
| PostgreSQL | 17.12, native Docker container (`postgres:17-alpine`)             |
| Valkey     | 8, native Docker container (`valkey/valkey:8-alpine`)             |
| Node.js    | 22.23.5                                                           |
| Clients    | 4 SSE clients over HTTP on localhost                              |

### 1. Wakeup: `poll` (default) vs `notify`

Relay defaults: poll 25 ms when busy, backing off to 250 ms when idle.

| Mode   | Pattern                         |     p50 |     p95 |     p99 |     max | Commits/s sustained | Lost |
| :----- | :------------------------------ | ------: | ------: | ------: | ------: | ------------------: | ---: |
| poll   | sparse (1 writer, every 100 ms) | 31.9 ms | 58.3 ms | 60.5 ms | 60.6 ms |                 n/a |    0 |
| poll   | busy (8 writers, 2,000 hints)   | 22.7 ms | 39.2 ms | 47.1 ms | 51.6 ms |           **3,565** |    0 |
| notify | sparse                          |  2.5 ms |  3.2 ms |  4.1 ms |  4.3 ms |                 n/a |    0 |
| notify | busy                            |  7.0 ms | 10.9 ms | 14.2 ms | 18.0 ms |           **2,733** |    0 |

Idle relay cost: 4.0 queries/s in both modes (one snapshot check per 250 ms poll, plus a
`leader_snapshot` write at most every 10 s).

- `notify` cuts sparse latency by >10x (2.5 ms vs 31.9 ms p50) and busy p99 by >3x (14.2 ms vs
  47.1 ms): the relay wakes on commit instead of on its next poll.
- `notify` also cut the writers' sustained commit rate by about 23% (2,733/s vs 3,565/s). Every
  committing transaction that called `pg_notify` serializes on PostgreSQL's notification queue
  lock at commit. That is the reason `poll` is the default (ADR-002); this run shows the cost on
  native PostgreSQL 17.
- `notify` does not reduce idle cost: the relay still polls at its idle interval as a fallback.

### 2. Fan-out: one process vs two pods through Valkey 8

Both use `poll`. `single`: relay and hub in one process, 4 clients. `redis`: two pods, the
leader publishing to Valkey 8, each pod reading it via `XREAD`, 2 clients per pod.

| Topology | Pattern |     p50 |     p95 |     p99 |     max | Commits/s | Lost |
| :------- | :------ | ------: | ------: | ------: | ------: | --------: | ---: |
| single   | sparse  | 32.9 ms | 58.7 ms | 60.1 ms | 60.4 ms |       n/a |    0 |
| single   | busy    | 21.3 ms | 38.9 ms | 43.2 ms | 63.0 ms |     4,816 |    0 |
| redis    | sparse  | 32.5 ms | 57.7 ms | 61.2 ms | 61.4 ms |       n/a |    0 |
| redis    | busy    | 21.7 ms | 39.1 ms | 41.4 ms | 44.2 ms |     4,594 |    0 |

- Against real Valkey 8 on Linux, the stream hop is within run-to-run poll noise (~0.4 ms at busy
  p50, 1.1 ms at sparse p99). Latency in both topologies is dominated by the relay's poll interval.
- Idle Valkey traffic: 0.2 entries/s (merged empty ticks, at most one per second, and only when
  the database snapshot actually moved).

### 3. Retention: dropping partitions vs `DELETE`

60,000 outbox rows written by 1,500 transactions (40 rows each), `txidSpan` 200. The same rows go
into an unpartitioned copy with the same index. Then everything older than the current snapshot
is removed: by `pruneExpiredPartitions` (detach and drop) on the outbox, and by `DELETE` on the
copy.

|                      |                   Partitioned outbox (drop) |             Plain table (`DELETE`) |
| :------------------- | ------------------------------------------: | ---------------------------------: |
| Bytes before         | 13.7 MB (56 partitions, incl. empty runway) |                             9.8 MB |
| Bytes right after    |                                  **1.3 MB** |             **9.8 MB** (unchanged) |
| Dead tuples left     |             none (whole partitions dropped) |                         **60,000** |
| Time                 |               87 ms (16 partitions dropped) |     34 ms `DELETE` + 8 ms `VACUUM` |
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

## Local reference run: Windows 11 on ARM (2026-12-02)

[`results/local-win-arm64-2026-12-02.json`](results/local-win-arm64-2026-12-02.json) records an
earlier local run on Windows 11 ARM64 (Snapdragon X2 Elite, embedded x64 PostgreSQL 17.12 under
emulation, in-process Redis stand-in, Node.js 26.13.1). It showed the same qualitative shapes
(`notify` ~10x lower latency and ~30% lower commit rate: 5,470/s vs 7,719/s; partition drop
13.7 MB → 1.2 MB with 0 dead tuples vs `DELETE` leaving 60,000 dead tuples). Use the native Linux
CI run above when quoting absolute numbers.

## Limitations

- One machine per run, and shared CI hardware for the published run. Expect run-to-run variance,
  especially in tails.
- Clients, writers, relay, hubs and (locally) Redis share one Node.js process and one machine,
  so they compete for CPU. Latency under load includes that contention.
- No network between components: everything is on localhost.
- The fan-out benchmark uses two pods. It shows the cost of the stream hop, not how far the
  design scales out; each pod reads the whole stream, so Redis read load grows with the number
  of pods.
