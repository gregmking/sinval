# sinval

**Authoritative-server real-time invalidation for PostgreSQL, SSE, and TanStack Query.**

Named after PostgreSQL's internal Shared Invalidation queue (`src/backend/storage/ipc/sinval.c`),
`sinval` sends contentless invalidation hints from PostgreSQL to browser clients over Server-Sent
Events. Clients always read actual rows through your existing HTTP APIs and PostgreSQL
`FORCE ROW LEVEL SECURITY`—no local-first client database, no duplicated authorization rules, and no
logical replication slots.

## Status

Milestone 1 is in progress:

- TLA+ specification of the snapshot-diff cursor, per-frame cursor rule, reconnect,
  partition-retention, and failover protocol (`spec/sinval.tla`). TLC checks it exhaustively at
  small bounds on every PR and by nightly random simulation at larger bounds; an executable
  fast-check mirror runs with the unit tests.
- `@sinval/core`: typed contract DSL (any synchronous [Standard Schema](https://standardschema.dev)
  validator: Zod, Valibot, ArkType, ...), contentless hint validation, `pg_snapshot` cursor codec
  (`v1` exact snapshot + `v1x` bounded fallback), SSE framing with the per-frame cursor rule.
- `@sinval/pg`: `xid8`-range partitioned outbox (no default partition; partitions attached
  without blocking writers; `DETACH CONCURRENTLY`/`FINALIZE` retention with time- and
  txid-based horizons), PgQ-style `pg_snapshot` diff relay with paged ticks, reconnect, and built-in
  partition maintenance (`poll` default + opt-in `notify`), streaming cursor replay, `QueryExecutor`
  (`pg` + `fromDrizzle`), and `FORCE RLS` transaction helpers.
- `@sinval/verify`: integration tests against real PostgreSQL (14–17 in CI) for: no lost events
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
  [ADR-003](docs/adr/003-xid8-partitioning-and-retention.md).
- **Formal model:** [spec/README.md](spec/README.md) (what is checked and how thoroughly) and
  [spec/sinval.tla](spec/sinval.tla).
- **Security:** [SECURITY.md](SECURITY.md).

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
```

Requires Node.js 22+ and, for the integration suite, PostgreSQL 14+.

Without `SINVAL_TEST_DATABASE_URL`, the suite starts a throwaway PostgreSQL 17 from the
`embedded-postgres` binaries. `embedded-postgres` ships no Windows-on-ARM build, so on win32/arm64
the harness runs the x64 binaries under Windows' built-in emulation instead; `pnpm-workspace.yaml`
sets `supportedArchitectures` so pnpm installs them. To replay a failing randomized run, set
`SINVAL_TEST_SEEDS` to the seed in the failing test's name (for example `SINVAL_TEST_SEEDS=7`).

## License

[MIT](LICENSE) © 2026 Gregory King
