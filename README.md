# sinval

**Authoritative-server real-time invalidation for PostgreSQL, SSE, and TanStack Query.**

Named after PostgreSQL's internal Shared Invalidation queue (`src/backend/storage/ipc/sinval.c`),
`sinval` sends contentless invalidation hints from PostgreSQL to browser clients over Server-Sent
Events. Clients always read actual rows through your existing HTTP APIs and PostgreSQL
`FORCE ROW LEVEL SECURITY`—no local-first client database, no duplicated authorization rules, and no
logical replication slots.

## Install

```bash
# server
npm install @sinvaljs/core @sinvaljs/pg @sinvaljs/server @sinvaljs/fastify pg fastify
# browser
npm install @sinvaljs/core @sinvaljs/client @sinvaljs/react-query @tanstack/react-query
```

The [quick start](docs/quickstart.md) builds a live task list in about five minutes.

| Package                                           | What it does                                                                |
| :------------------------------------------------ | :-------------------------------------------------------------------------- |
| [`@sinvaljs/core`](packages/core)                 | Contract, scope keys, SSE wire format, cursors and epochs                   |
| [`@sinvaljs/pg`](packages/pg)                     | Emit hints in your transactions; the relay; outbox partitions and retention |
| [`@sinvaljs/server`](packages/server)             | The SSE hub, and a Web `Request`/`Response` handler                         |
| [`@sinvaljs/fastify`](packages/fastify)           | Fastify 5 route for the hub                                                 |
| [`@sinvaljs/client`](packages/client)             | fetch-based SSE client with resume, backoff and auth refresh                |
| [`@sinvaljs/react-query`](packages/react-query)   | TanStack Query invalidation, epoch fencing and stream-to-database cutover   |
| [`@sinvaljs/broker-redis`](packages/broker-redis) | Fan-out to several server instances through a Redis/Valkey stream           |

All packages are ESM only. The server packages need Node.js 22+ and PostgreSQL 14+.

## Status

Milestone 4 (multi-pod fan-out and benchmarks) builds on Milestones 1 to 3:

- `@sinvaljs/broker-redis`: the relay leader publishes its ticks to a Redis/Valkey stream
  (`SinvalRedisPublisher`, `XADD MAXLEN ~`), and every pod reads the whole stream with its own
  `XREAD` (`SinvalRedisSubscriber`), never a consumer group. Redis is a fast path, not the source
  of truth: a pod checks that ticks arrive contiguously and reads anything missing (trimmed
  entries, a leader that died mid-tick, a vanished stream, a corrupt entry) from the PostgreSQL
  outbox ([ADR-006](docs/adr/006-redis-valkey-stream-fanout.md)). Works with `ioredis` as is;
  any client with a `call(command, ...args)` fits.
- `SinvalHub` now refuses a broken tick feed: a tick that starts past what a connection has gets
  `resync_required` (`broker_gap`) instead of a silent skip.
- An idle relay now stays idle: it used to tick (and publish) forever, because persisting its
  snapshot is itself a write (found by the benchmarks; `idlePersistMs`).
- Milestone 4 gate (I-7, `packages/verify/src/fanout.integration.test.ts`, real PostgreSQL and
  Redis 7 / Valkey 8 in CI): every pod delivers every hint exactly once; an idle deployment
  writes nothing; an `XREADGROUP` negative control loses hints on both pods; leader failover
  mid-storm, a whole pod dying (clients resume on another pod), a trimmed stream, retention loss,
  Redis connections cut under every pod, revocation on a non-leader pod, and an agent run whose
  tool-call writes reach viewers on either pod before the cutover hands off. A property test
  drives the subscriber through random trims, partial ticks, failovers, duplicate, zombie and
  corrupt entries, and Redis errors.
- Benchmarks (`pnpm bench`, [benchmarks/v1-results.md](benchmarks/v1-results.md), methodology in
  [ADR-008](docs/adr/008-falsifiable-verification-and-benchmarks.md)): poll vs notify latency and
  idle cost, one process vs two pods through Redis, and partition retention vs `DELETE`.

Milestone 3 (browser client and TanStack Query):

- `@sinvaljs/client`: `SinvalEventSource`, a fetch-based SSE client (any auth header, refresh on 401,
  stop on 403, decorrelated-jitter reconnects, heartbeat watchdog, pause while the page is hidden
  and catch up when it is visible), plus `InvalidationCoalescer` and `EpochFence`.
- `@sinvaljs/react-query`: `SinvalQueryBridge` routes hints to queries by `meta` (`sinvalMeta` or
  contract-checked `createContractHelpers(contract)`), coalesces bursts and jitters refetches per
  client, resets revoked scopes, and fences `queryFn` results and `setQueryData` by epoch;
  `useSinvalCutover` hands a live AI stream over to the committed rows without a stale or blank
  frame ([ADR-005](docs/adr/005-tanstack-query-coalescing-jitter-and-epoch-fencing.md),
  [ADR-007](docs/adr/007-stream-to-db-cutover.md)).
- Epochs: `readSinvalEpoch(tx)` (`@sinvaljs/pg`) gives a response's exact PostgreSQL snapshot,
  including the writer's own transaction, under `REPEATABLE READ`; `setSinvalEpoch`
  (`@sinvaljs/fastify`) sends it as `X-Sinval-Epoch`.
- Milestone 3 gate: on real PostgreSQL, epoch order agrees with data order for every pair of
  responses and the fenced cache never regresses over 50 delivery orders (I-6 a, with a negative
  control); 500 rows across 100 viewers cost at most 5 refetches per query, spread by jitter
  (I-6 b); viewers converge over HTTP under writes and reconnects; and the cutover hands off a real
  commit.

Milestone 2 (SSE delivery):

- `@sinvaljs/server`: `SinvalHub` (a framework-agnostic SSE hub) and `createSinvalHandler` (a
  Web-Standard `Request`/`Response` SSE handler for Hono, Next.js Route Handlers, Bun, and Node
  22+). It runs one stream per connection over many scopes, filters by tenant and scope on write
  (live and replay), authorizes all-or-nothing on connect, revokes within one relay tick via
  `sinval.revoked` control events (`emitRevocation`), replays `Last-Event-ID` with
  `resync_required` past retention, and evicts slow or backlogged consumers instead of buffering
  without bound ([ADR-004](docs/adr/004-sse-hub-isolation-revocation-and-backpressure.md)).
- `@sinvaljs/fastify`: Fastify 5 route that serves a hub (401/400/403, keeps CORS headers,
  `Last-Event-ID` header or `lastEventId` query).
- Milestone 2 gate (`packages/verify/src/hub.integration.test.ts`, real PostgreSQL over HTTP, run
  once through `@sinvaljs/fastify` and once through `createSinvalHandler` on `@hono/node-server`):
  no cross-tenant hints on a shared scope key; a revocation blocks hints that commit after
  it, even ones ordered before it in the same tick; a revocation racing authorization still applies;
  exact replay on reconnect; one `resync_required` after retention loss; lossless resume after
  eviction; and a chaos run with random disconnects and rolled-back writers.

Milestone 1:

- TLA+ specification of the snapshot-diff cursor, per-frame cursor rule, reconnect,
  partition-retention, and failover protocol (`spec/sinval.tla`). TLC checks it exhaustively at
  small bounds on every PR and by nightly random simulation at larger bounds; an executable
  fast-check mirror runs with the unit tests.
- `@sinvaljs/core`: typed contract DSL (any synchronous [Standard Schema](https://standardschema.dev)
  validator: Zod, Valibot, ArkType, ...), contentless hint validation, `pg_snapshot` cursor codec
  (`v1` exact snapshot + `v1x` bounded fallback), SSE framing with the per-frame cursor rule.
- `@sinvaljs/pg`: `xid8`-range partitioned outbox (no default partition; partitions attached
  without blocking writers; `DETACH CONCURRENTLY`/`FINALIZE` retention with time- and
  txid-based horizons), PgQ-style `pg_snapshot` diff relay with paged ticks, reconnect, and built-in
  partition maintenance (`poll` default + opt-in `notify`), streaming cursor replay, `QueryExecutor`
  (`pg` + `fromDrizzle`), and `FORCE RLS` transaction helpers.
- `@sinvaljs/verify`: integration tests against real PostgreSQL (14–17 in CI) for: no lost events
  under inverted commit order and random mid-tick disconnects (seeded, replayable via
  `SINVAL_TEST_SEEDS`), an open emitting transaction blocking neither partition creation nor
  writers, interrupted detaches being finalized, retention changing during a replay, paging, runway
  exhaustion and top-up, relay session loss, Drizzle transactions, and RLS with no tenant leaking
  across pooled connections. Reproducible counterexamples show naive `BIGSERIAL` pollers and naive
  resume cursors losing events on the same workloads.

Tests demonstrate these properties on the schedules they run; they are not a proof. The TLA+ model
is checked exhaustively only within its small bounds (3 transactions); larger bounds are sampled,
not exhausted. [spec/README.md](spec/README.md) lists exactly what each check covers.

## Documentation

- **Design records:** [ADR-001](docs/adr/001-contentless-invalidation-first.md),
  [ADR-002](docs/adr/002-snapshot-diff-outbox-and-wakeups.md),
  [ADR-003](docs/adr/003-xid8-partitioning-and-retention.md),
  [ADR-004](docs/adr/004-sse-hub-isolation-revocation-and-backpressure.md),
  [ADR-005](docs/adr/005-tanstack-query-coalescing-jitter-and-epoch-fencing.md),
  [ADR-006](docs/adr/006-redis-valkey-stream-fanout.md),
  [ADR-007](docs/adr/007-stream-to-db-cutover.md),
  [ADR-008](docs/adr/008-falsifiable-verification-and-benchmarks.md).
- **Benchmarks:** [benchmarks/v1-results.md](benchmarks/v1-results.md).
- **Formal model:** [spec/README.md](spec/README.md) (what is checked and how thoroughly) and
  [spec/sinval.tla](spec/sinval.tla).
- **Security:** [SECURITY.md](SECURITY.md).
- **Releasing:** [RELEASING.md](RELEASING.md).

## Development

```bash
pnpm install
pnpm build
pnpm typecheck
pnpm lint
pnpm format:check
pnpm test:unit
pnpm test:integration   # uses SINVAL_TEST_DATABASE_URL if set, or spins up embedded-postgres locally
pnpm test:coverage      # unit + integration with coverage thresholds (what CI enforces)
pnpm bench              # benchmarks; writes benchmarks/results/<SINVAL_BENCH_LABEL or local>.json
pnpm check:packages     # pack, publint, attw, then install the tarballs into a fresh project
```

Requires Node.js 22+ and, for the integration suite, PostgreSQL 14+. The fan-out tests use
`SINVAL_TEST_REDIS_URL` (Redis 7+ or Valkey 8+; `docker compose up` starts both PostgreSQL and
Valkey); without it they run against an in-process stand-in that speaks enough of the Redis
protocol for streams.

Without `SINVAL_TEST_DATABASE_URL`, the suite starts a throwaway PostgreSQL 17 from the
`embedded-postgres` binaries. `embedded-postgres` ships no Windows-on-ARM build, so on win32/arm64
the harness runs the x64 binaries under Windows' built-in emulation instead; `pnpm-workspace.yaml`
sets `supportedArchitectures` so pnpm installs them. To replay a failing randomized run, set
`SINVAL_TEST_SEEDS` to the seed in the failing test's name (for example `SINVAL_TEST_SEEDS=7`).

## License

[MIT](LICENSE) © 2026 Gregory King
