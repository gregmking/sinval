# ADR-001: Contentless Invalidation-First Sync vs. Row Replication

- **Status:** Accepted
- **Date:** 2026-12-02

## Context

Multi-user web applications backed by PostgreSQL and TanStack Query need to reflect server-side
writes quickly across open browser tabs without asking users to refresh. Two broad architectural
families exist:

1. **Row-replication / local-first sync** (ElectricSQL, Rocicorp Zero, PowerSync, Supabase
   Postgres Changes): stream table rows or deltas directly to a client store.
2. **Invalidation-first ("poke") sync** (Replicache's poke pattern, Supabase Broadcast from
   Database): send a small change signal telling clients which query scopes became stale, and let
   clients refetch canonical data through normal HTTP APIs.

In multi-tenant SaaS products with non-trivial PostgreSQL Row-Level Security (RLS) and derived
response fields, row-replication systems require either evaluating RLS per subscriber per event
inside the streaming pipeline (Supabase Postgres Changes' N×M bottleneck) or building a second
authorization layer / BFF proxy in front of the sync service (ElectricSQL, Zero custom endpoints,
PowerSync sync streams).

## Decision

`sinval` implements **strictly contentless invalidation-first sync**:

1. Outbox records and SSE frames carry only `scopeKey`, `eventType`, and an optional opaque
   `entityId` (UUID/ULID). Mutable row attributes (e.g., `status`, titles, comments, PII) are
   explicitly excluded from the wire contract.
2. All data reads execute through the application's existing HTTP endpoints under PostgreSQL
   `FORCE ROW LEVEL SECURITY` using transaction-local `set_config('app.tenant_id', ..., true)` on a
   non-owner role.
3. SSE subscriptions are authorized at connect time via `authorizeScopes(ctx, requestedScopes)` and
   pruned via `sinval.revoke(tx, ...)` control events when permissions change.

## Consequences

- **One authorization boundary:** Application endpoints and PostgreSQL RLS remain the sole owner of
  row visibility, derived fields, and redaction.
- **No logical replication slot pressure:** `sinval` reads an append-only outbox table rather than
  attaching a WAL logical replication slot that can pin primary disk if a consumer stalls.
- **Extra HTTP round-trip on change:** Clients perform a normal HTTP refetch after receiving a hint
  (mitigated by write-storm coalescing and decorrelated jitter). Workloads needing offline writes or
  sub-10ms local joins should use a local-first engine instead.
- **Metadata side-channel:** Contentless hints still reveal that an opaque entity ID within an
  authorized scope changed at a given timestamp. `SECURITY.md` documents this explicitly and advises
  using unguessable opaque IDs rather than sequential integers.
