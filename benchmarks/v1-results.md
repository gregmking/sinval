# sinval v1 benchmark results

How these were measured, and what they do and do not mean, is in
[ADR-008](../docs/adr/008-falsifiable-verification-and-benchmarks.md). In short: latency from
`COMMIT` acknowledged to the SSE frame parsed by a client, every client's copy of every hint
counted; each configuration run 5 times on a fresh schema, in alternating order; numbers below
are the **median across runs, with the min–max range in parentheses**. A difference is called a
difference only when the ranges do not overlap. These show the **shape** of each trade-off. They
are not a capacity figure for your deployment.

Reproduce with `pnpm bench` (set `SINVAL_TEST_DATABASE_URL` and `SINVAL_TEST_REDIS_URL`, or let it
start an embedded PostgreSQL and the Redis stand-in; `SINVAL_BENCH_REPEATS` sets the number of
runs). The raw records, every run included, are in [`results/`](results/).

## Run: GitHub Actions Linux runner (2026-12-02, 5 runs per configuration)

[`results/github-ubuntu-latest.json`](results/github-ubuntu-latest.json)

|            |                                                        |
| :--------- | :----------------------------------------------------- |
| Machine    | `ubuntu-latest`, 4 x Intel Xeon Platinum 8573C, 16 GiB |
| PostgreSQL | 17.12, Docker service container (`postgres:17-alpine`) |
| Valkey     | 8, Docker service container (`valkey/valkey:8-alpine`) |
| Node.js    | 22.23.5                                                |
| Clients    | 4 SSE clients over HTTP on localhost                   |

### 1. Wakeup: `poll` (default) vs `notify`

Relay defaults: poll 25 ms when busy, backing off to 250 ms when idle. One process.

| Mode   | Pattern                         | p50 (ms)         | p95 (ms)         | p99 (ms)         | Commits/s sustained     | Lost |
| :----- | :------------------------------ | :--------------- | :--------------- | :--------------- | :---------------------- | ---: |
| poll   | sparse (1 writer, every 100 ms) | 32.6 (31.9–32.8) | 58.6 (58.4–59.2) | 59.7 (58.9–80.9) | n/a                     |    0 |
| poll   | busy (8 writers, 2,000 hints)   | 21.2 (20.0–21.2) | 36.6 (35.2–38.8) | 39.8 (37.0–67.8) | **4,433** (711–4,714)   |    0 |
| notify | sparse                          | 2.2 (2.0–2.2)    | 3.1 (2.5–3.8)    | 4.8 (3.2–13.2)   | n/a                     |    0 |
| notify | busy                            | 5.6 (5.4–5.9)    | 9.0 (8.5–10.1)   | 12.5 (11.2–13.4) | **2,659** (2,451–2,748) |    0 |

Idle relay cost: 4.0 queries/s in both modes, in every run (one snapshot check per 250 ms poll,
plus a `leader_snapshot` write at most every 10 s).

- **Latency: a clear difference.** `notify` cuts sparse p50 latency about 15x (2.2 ms vs 32.6 ms)
  and busy p99 about 3x (12.5 ms vs 39.8 ms), with ranges far apart: the relay wakes on commit
  instead of on its next poll.
- **Commit rate: likely, but not established by this run.** The `notify` median is 40% lower
  (2,659/s vs 4,433/s), and four of the five `poll` runs (4,417 to 4,714) sit well above every
  `notify` run (2,451 to 2,748). The ranges still overlap, because of one `poll` run at 711/s:
  the first configuration measured in the whole job, so probably a cold start, though that was
  not checked. By the rule above this run does not establish the cost. The mechanism that would
  explain it is real (every transaction that calls `pg_notify` serializes on PostgreSQL's
  notification queue lock at commit), and it is the reason `poll` is the default (ADR-002).
- `notify` does not reduce idle cost: the relay still polls at its idle interval as a fallback.

The earlier single-run version of this report claimed a 23% commit-rate cost. In that run, two
identical `poll` configurations (one here, one in section 2) differed by 35% (3,565/s vs
4,816/s), so one run could not support it. With repeated runs the same two configurations agree
(4,433/s and 4,555/s medians).

### 2. Fan-out: one process vs two pods through Valkey 8

Both use `poll`. `single`: relay and hub in one process, 4 clients. `redis`: two pods, the
leader publishing to Valkey 8, each pod reading it with `XREAD`, 2 clients per pod.

| Topology | Pattern | p50 (ms)         | p95 (ms)         | p99 (ms)         | Commits/s           | Lost |
| :------- | :------ | :--------------- | :--------------- | :--------------- | :------------------ | ---: |
| single   | sparse  | 31.5 (30.3–32.3) | 58.6 (56.8–58.8) | 59.8 (59.6–60.7) | n/a                 |    0 |
| single   | busy    | 20.4 (20.0–20.6) | 35.2 (35.1–35.7) | 37.3 (37.0–38.6) | 4,555 (4,391–4,577) |    0 |
| redis    | sparse  | 31.6 (31.3–33.2) | 58.6 (58.0–59.3) | 60.8 (60.5–62.2) | n/a                 |    0 |
| redis    | busy    | 21.9 (21.4–22.2) | 38.0 (37.4–38.8) | 41.1 (39.6–43.3) | 4,367 (4,147–4,526) |    0 |

- **Under load, the stream hop costs a little, measurably:** +1.5 ms at p50, +2.8 ms at p95 and
  +3.8 ms at p99, with ranges that do not overlap.
- **Sparse latency and commit rate: no difference this run could detect** (overlapping ranges).
  Latency in both topologies is dominated by the relay's poll interval.
- Idle Valkey traffic: 0.2 entries/s (0.2–0.4): merged empty ticks, at most one per second, and
  only when the database snapshot actually moved.

### 3. Retention: dropping partitions vs `DELETE`

60,000 outbox rows written by 1,500 transactions (40 rows each), `txidSpan` 200. The same rows go
into an unpartitioned copy with the same index. Then everything older than the current snapshot
is removed: by `pruneExpiredPartitions` (detach and drop) on the outbox, and by `DELETE` on the
copy.

|                      |                      Partitioned outbox (drop) |                         Plain table (`DELETE`) |
| :------------------- | ---------------------------------------------: | ---------------------------------------------: |
| Bytes before         | 13.7 MB (55–56 partitions, incl. empty runway) |                                         9.8 MB |
| Bytes right after    |                           **1.3 MB** (1.1–1.7) |                         **9.8 MB** (unchanged) |
| Dead tuples left     |                none (whole partitions dropped) |                        **60,000** in every run |
| Time                 |      102 ms (97–108), 15–16 partitions dropped | 34 ms (33–122) `DELETE` + 9 ms (9–12) `VACUUM` |
| Bytes after `VACUUM` |                                            n/a |             4.2 MB (the index keeps its pages) |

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

## Local reference run: Windows 11 on ARM (2026-12-02, single run)

[`results/local-win-arm64-2026-12-02.json`](results/local-win-arm64-2026-12-02.json) records an
earlier single run on Windows 11 ARM64 (Snapdragon X2 Elite, embedded x64 PostgreSQL 17.12 under
emulation, in-process Redis stand-in, Node.js 26.13.1), from before repeats were added. Its
latency and retention shapes match the CI run. Its commit-rate comparison is a single run and
should not be quoted. Use the CI run above for numbers.

## Limitations

- One machine per job, and shared CI hardware for the published run. Five runs narrow the noise
  but do not remove it; tails (p99, max) vary most.
- Clients, writers, relay, hubs and (locally) Redis share one Node.js process and one machine,
  so they compete for CPU. Latency under load includes that contention.
- No network between components: everything is on localhost.
- The fan-out benchmark uses two pods. It shows the cost of the stream hop, not how far the
  design scales out; each pod reads the whole stream, so Redis read load grows with the number
  of pods.
