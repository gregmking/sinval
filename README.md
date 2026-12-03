# sinval

[![CI](https://github.com/gregmking/sinval/actions/workflows/ci.yml/badge.svg)](https://github.com/gregmking/sinval/actions/workflows/ci.yml)
[![npm](https://img.shields.io/npm/v/@sinvaljs/core?label=%40sinvaljs%2Fcore)](https://www.npmjs.com/package/@sinvaljs/core)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Tells browsers when the PostgreSQL rows they show have changed, without missing a commit,
leaking across tenants, or flooding the database with refetches.**

When a transaction commits, sinval sends every browser watching the affected scope a small hint
over Server-Sent Events: "`task.changed` in project `7c4a…`". The hint carries no row data.
TanStack Query refetches through your existing API, so reads keep your authorization and
PostgreSQL row-level security. There is no client-side database to sync, no second copy of your
access rules, and no logical replication slot.

- **[Documentation](https://gregmking.github.io/sinval/):** guides for every server and client package, operations notes,
  and the full API reference.
- **[Project page](https://gregmking.com/projects/sinval):** each guarantee below replayed as an
  interactive figure from a recorded run against a real deployment.
- **[Essay](https://gregmking.com/writing/postgres-commits-out-of-order):** why id-based change
  feeds lose events, and how a snapshot diff avoids it.

The name comes from PostgreSQL's own shared invalidation queue
(`src/backend/storage/ipc/sinval.c`), which tells backends when their cached catalog entries are
stale.

## The problem it solves

The usual way to push database changes to a browser is an outbox table polled with
`WHERE id > last_seen`. That loses rows. A sequence hands out ids when rows are inserted, but rows
become visible when their transactions commit, and those orders differ:

| Time | Transaction A        | Transaction B        | Reader                                       |
| :--- | :------------------- | :------------------- | :------------------------------------------- |
| 1    | inserts, gets id 100 |                      |                                              |
| 2    |                      | inserts, gets id 101 |                                              |
| 3    |                      | commits              |                                              |
| 4    |                      |                      | reads `id > 99`: sees 101, cursor is now 101 |
| 5    | commits              |                      |                                              |
| 6    |                      |                      | reads `id > 101`: row 100 is never read      |

sinval's relay compares PostgreSQL snapshots (`pg_current_snapshot()`) instead of ids, in the style
of Skype's PgQ. Every committed row becomes visible between exactly one pair of consecutive
snapshots, so it is read exactly once, whatever order transactions commit in. The cursor sent to
the browser as the SSE `Last-Event-ID` is the snapshot too, so a reconnecting tab resumes exactly
where it stopped.

## What it looks like

Emit a hint in the same transaction as the write. If the transaction rolls back, so does the hint:

```ts
await withTenantTransaction(pool, user.tenantId, async (tx) => {
  const { rows } = await tx.query(
    'INSERT INTO tasks (tenant_id, project_id, title) VALUES ($1, $2, $3) RETURNING id',
    [user.tenantId, projectId, title],
  );
  await emitHint(tx, contract, 'task.changed', {
    tenantId: user.tenantId,
    scope: { projectId },
    entityId: rows[0].id,
  });
});
```

In the browser, each query declares which hints invalidate it, checked against a shared contract
at compile time:

```tsx
const tasks = useQuery({
  queryKey: ['tasks', projectId],
  meta: sinval.meta({ scopes: [['project', { projectId }]], events: ['task.changed'] }),
  queryFn: () => fetch(`/projects/${projectId}/tasks`).then((res) => res.json()),
});
```

The [quick start](https://gregmking.github.io/sinval/quick-start/) builds a complete live task list in about five minutes. Its
code is in [`examples/quickstart`](examples/quickstart), and CI typechecks it against the
published packages.

## How it works

```mermaid
flowchart LR
  A[Your transaction<br/>writes rows + hint] --> B[(Outbox<br/>xid8 partitions)]
  B --> C[Relay<br/>snapshot diff]
  C -->|several instances| D[Redis / Valkey stream]
  C --> E[SSE hub<br/>authorize, filter]
  D --> E
  E --> F[Browser<br/>TanStack Query refetch]
```

1. **Emit.** `emitHint` writes to the outbox inside your transaction. A hint names a tenant, a
   scope (a project, a workspace, a run) and optionally an entity id.
2. **Relay.** One relay, elected with an advisory lock, diffs snapshots and reads newly committed
   hints. It polls every 25 ms while busy and backs off to 250 ms when idle; `LISTEN/NOTIFY`
   wakeups are opt-in.
3. **Fan out.** With several server instances, the leader publishes each batch to a Redis or Valkey
   stream and every instance reads all of it with `XREAD`. Redis is a fast path only: an instance
   that finds a gap reads the missing range from PostgreSQL.
4. **Deliver.** The hub authorizes a connection's scopes when it opens and filters every hint by
   tenant and scope before writing it. Slow consumers are evicted rather than buffered without
   bound, and resume without loss.
5. **Refetch.** The TanStack Query bridge matches hints to queries, merges bursts over a short
   window, and spreads refetches per browser, so a storm of writes costs each viewer a few
   requests rather than one per row.

The outbox is partitioned by transaction-id range, and old partitions are dropped whole, so
retention leaves no dead tuples for `VACUUM`.

## What it guarantees, and how that is checked

| Invariant                    | Meaning                                                                                                      |
| :--------------------------- | :----------------------------------------------------------------------------------------------------------- |
| I-1 No lost events           | Every committed hint is delivered, whatever order transactions commit in and however often clients reconnect |
| I-2 Maintenance never blocks | Creating and retiring partitions never blocks writers                                                        |
| I-3 Tenant isolation         | A connection never receives another tenant's hints, even on an identical scope key                           |
| I-4 Revocation first         | Once access is revoked, no hint that committed after the revocation reaches that connection                  |
| I-5 Exact resume             | A reconnect replays exactly what was missed, or says `resync_required` once                                  |
| I-6 Client cache             | An older response never overwrites newer data, and bursts cost a bounded number of refetches                 |
| I-7 Multi-instance fan-out   | Every instance delivers every hint exactly once, through leader failover and stream trims                    |

Each invariant has integration tests against real PostgreSQL (14 to 17 in CI) and, for fan-out,
real Redis 7 and Valkey 8. The tests are held to three rules
([ADR-008](docs/adr/008-falsifiable-verification-and-benchmarks.md)):

- **A negative control must fail them.** A naive `BIGSERIAL` poller and a naive resume cursor lose
  events on the same workload sinval passes. A consumer-group fan-out loses hints on both
  instances.
- **Breaking the line that makes a property hold must fail them.** Each gate was mutation-checked.
- **Injected faults must provably happen.** Chaos tests assert that their disconnects, trims and
  failovers actually hit.

The delivery protocol is also specified in [TLA+](spec/sinval.tla). TLC explores every reachable
state at small bounds (three transactions) on every pull request, and a variant with a naive cursor
rule must produce a counterexample. Larger bounds are sampled nightly.

These checks show the properties held on the schedules they ran. They are evidence, not proof.
[spec/README.md](spec/README.md) lists exactly what each check covers.

## Performance

From the [v1 benchmarks](benchmarks/v1-results.md) (GitHub Actions runner, PostgreSQL 17, Valkey
8, medians of 5 runs). They show the shape of each trade-off, not a capacity figure:

- **Latency, commit to browser:** about 33 ms at p50 for sparse writes with the default polling,
  and 2 ms with `notify` wakeups. Under load (8 writers), 21 ms with polling.
- **Sustained writes:** about 4,400 commits/s with polling. No hint was lost in any run.
- **Two instances through Valkey:** +1.5 ms at p50 under load, compared with one process.
- **Idle cost:** 4 small queries per second.
- **Retention:** dropping partitions left 1.3 MB and no dead tuples; `DELETE` left 9.8 MB and
  60,000 dead tuples.

## Packages

```bash
# server
npm install @sinvaljs/core @sinvaljs/pg @sinvaljs/server @sinvaljs/fastify pg fastify
# browser, with React and TanStack Query
npm install @sinvaljs/core @sinvaljs/client @sinvaljs/react-query @tanstack/react-query
# browser, with Vue and TanStack Query
npm install @sinvaljs/core @sinvaljs/client @sinvaljs/vue-query @tanstack/vue-query
```

| Package                                               | What it does                                                                                 |
| :---------------------------------------------------- | :------------------------------------------------------------------------------------------- |
| [`@sinvaljs/core`](packages/core)                     | Contract, scope keys, SSE wire format, cursors and epochs                                    |
| [`@sinvaljs/pg`](packages/pg)                         | Emit hints in your transactions (TypeScript or SQL); the relay; partitions and retention     |
| [`@sinvaljs/server`](packages/server)                 | The SSE hub, and a Web `Request`/`Response` handler                                          |
| [`@sinvaljs/fastify`](packages/fastify)               | Fastify 5 route for the hub                                                                  |
| [`@sinvaljs/client`](packages/client)                 | fetch-based SSE client with resume, backoff and auth refresh                                 |
| [`@sinvaljs/tanstack-query`](packages/tanstack-query) | TanStack Query invalidation, epoch fencing and stream-to-database cutover, for any framework |
| [`@sinvaljs/react-query`](packages/react-query)       | The above, plus a React provider and hooks                                                   |
| [`@sinvaljs/vue-query`](packages/vue-query)           | The above, plus a Vue plugin and composables                                                 |
| [`@sinvaljs/rtk-query`](packages/rtk-query)           | Redux Toolkit Query: scopes as tags, invalidated in coalesced batches                        |
| [`@sinvaljs/swr`](packages/swr)                       | SWR: keys revalidated in coalesced batches, with optional epoch fencing                      |
| [`@sinvaljs/broker-redis`](packages/broker-redis)     | Fan-out to several server instances through a Redis/Valkey stream                            |
| [`@sinvaljs/standalone`](packages/standalone)         | The relay, hub and SSE route as a service (npm CLI or container image), for any backend      |

Backend not in Node.js? Hints can be emitted from SQL in any language's transaction
(`SELECT sinval_emit_hint(...)`), with scope keys that match the TypeScript contract byte for
byte; see [Emitting hints from SQL](https://gregmking.github.io/sinval/guides/emitting-from-sql/). Run
[`@sinvaljs/standalone`](packages/standalone) beside your app to serve the hint stream, as the
[Django and Go examples](examples/polyglot) do.

No TanStack Query? [`@sinvaljs/rtk-query`](packages/rtk-query) and
[`@sinvaljs/swr`](packages/swr) connect hints to RTK Query and SWR. For anything else,
`@sinvaljs/client` exports `SinvalInvalidator` (coalesced, jittered invalidation batches) and
`EpochGuard` (drop responses older than what is shown), the cache-independent parts of the
bridge.

All packages are ESM only. The server packages need Node.js 22+ and PostgreSQL 14+. The web
handler in `@sinvaljs/server` works with Hono, Next.js route handlers, Bun and Deno. Contracts
accept any synchronous [Standard Schema](https://standardschema.dev) validator (Zod, Valibot,
ArkType).

## Status

Published on npm under `@sinvaljs/*` (versions and changes in the [releases](https://github.com/gregmking/sinval/releases)). The API may change before 1.0.

Known costs:

- **Polling by default.** An idle deployment still runs about 4 small queries a second, and
  commit-to-browser latency is tens of milliseconds. `notify` narrows that, but every committing
  transaction that calls `pg_notify` queues on one global lock, so it is opt-in
  ([ADR-002](docs/adr/002-snapshot-diff-outbox-and-wakeups.md)).
- **Epochs need `REPEATABLE READ`.** Responses that carry the snapshot they were read at, so the
  client can drop stale data, must be read under it, and concurrent writers to the same row must
  then retry. Epochs are optional.
- **The relay needs a session-mode connection,** not one behind a transaction-pooling PgBouncer.

Next: examples for Hono and Next.js, and automated mutation testing for the gates, which are
checked by hand today.

## Documentation

The documentation site is **[gregmking.github.io/sinval](https://gregmking.github.io/sinval/)**. Its source is in
[`website/`](website), and it is rebuilt on every change to `main`.

- **Getting started:** the [quick start](https://gregmking.github.io/sinval/quick-start/) and its
  [example code](examples/quickstart).
- **Other backend languages:** [emitting hints from SQL](https://gregmking.github.io/sinval/guides/emitting-from-sql/), the
  [standalone service](https://gregmking.github.io/sinval/guides/standalone-service/), and
  [Django and Go examples](examples/polyglot).
- **Operating it:** [deployment](https://gregmking.github.io/sinval/operations/deployment/),
  [monitoring](https://gregmking.github.io/sinval/operations/monitoring/) and [troubleshooting](https://gregmking.github.io/sinval/operations/troubleshooting/).
- **API reference:** [every export of every package](https://gregmking.github.io/sinval/reference/api/).
- **Design:** [architecture decision records](docs/adr/) ADR-001 to ADR-009, covering
  contentless hints, the snapshot-diff outbox, partitioning and retention, hub isolation and
  revocation, client coalescing and epoch fencing, Redis fan-out, the stream-to-database cutover,
  the verification method, and emitting from any language.
- **Verification:** [spec/README.md](spec/README.md) (what the TLA+ model checks, and how
  thoroughly) and the [benchmark results](benchmarks/v1-results.md).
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
pnpm test:integration   # SINVAL_TEST_DATABASE_URL if set, else an embedded PostgreSQL 17
pnpm test:coverage      # unit + integration with the coverage thresholds CI enforces
pnpm bench              # writes benchmarks/results/<SINVAL_BENCH_LABEL or local>.json
pnpm check:packages     # pack, publint, attw, then install the tarballs into a fresh project
```

Requires Node.js 22+. The fan-out tests use `SINVAL_TEST_REDIS_URL` (Redis 7+ or Valkey 8+;
`docker compose up` starts PostgreSQL and Valkey). Without it they run against an in-process
stand-in that speaks enough of the Redis protocol for streams. To replay a failing randomized run,
set `SINVAL_TEST_SEEDS` to the seed in the failing test's name.

On Windows on ARM, where `embedded-postgres` has no native build, the harness runs the x64
binaries under emulation; `pnpm-workspace.yaml` sets `supportedArchitectures` so pnpm installs
them.

## License

[MIT](LICENSE) © 2026 Gregory King
