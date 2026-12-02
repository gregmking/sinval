# sinval

**Authoritative-server real-time invalidation for PostgreSQL, SSE, and TanStack Query.**

Named after PostgreSQL's internal Shared Invalidation queue (`src/backend/storage/ipc/sinval.c`),
`sinval` sends contentless invalidation hints from PostgreSQL to browser clients over Server-Sent
Events. Clients always read actual rows through your existing HTTP APIs and PostgreSQL
`FORCE ROW LEVEL SECURITY`—no local-first client database, no duplicated authorization rules, and no
logical replication slots.

## Status

Milestone 1 is in progress:

- Formal TLA+ specification of the snapshot-diff cursor, reconnect, partition-retention, and
  failover protocol (`spec/sinval.tla`).
- `@sinval/core`: typed contract DSL, contentless hint validation, `pg_snapshot` cursor codec
  (`v1` exact snapshot + `v1x` bounded fallback), wire framing.
- `@sinval/pg`: `xid8`-range partitioned outbox (no default partition; `DETACH CONCURRENTLY`
  retention with `min_retained_txid` expiry tracking), PgQ-style `pg_snapshot` diff relay
  (`poll` default + opt-in `notify`), `QueryExecutor` (`pg` + `fromDrizzle`), and `FORCE RLS`
  transaction helpers.
- `@sinval/verify`: real PostgreSQL verification suite proving MVCC commit-order safety,
  mid-gap reconnect safety, stalled-`xmin` resilience, and non-blocking retention drops—alongside
  reproducible counterexamples showing naive `BIGSERIAL` pollers, naive resume cursors, and global
  sequence fences failing on the same workloads.

## Documentation

- **Design records:** [ADR-001](docs/adr/001-contentless-invalidation-first.md),
  [ADR-002](docs/adr/002-snapshot-diff-outbox-and-wakeups.md),
  [ADR-003](docs/adr/003-xid8-partitioning-and-retention.md).
- **Formal model:** [spec/sinval.tla](spec/sinval.tla) and [spec/sinval.cfg](spec/sinval.cfg).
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
```

## License

[MIT](LICENSE) © 2026 Gregory King
