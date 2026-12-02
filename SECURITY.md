# Security Policy

## Reporting a vulnerability

Report suspected vulnerabilities privately via GitHub private vulnerability reporting on this
repository rather than opening a public issue.

## Threat model

`sinval` pushes **contentless invalidation hints** from PostgreSQL to authenticated browser clients
over Server-Sent Events (SSE). Actual data rows are never placed in the outbox or transmitted over
SSE; clients always refetch canonical state through your existing HTTP endpoints protected by
PostgreSQL `FORCE ROW LEVEL SECURITY`.

### Trust boundaries

| Boundary                       | Control                                                                                                                                                                                     | Known limitation / residual risk                                                                                                                                                             |
| :----------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Wire hints**                 | Hints contain only `scopeKey`, `eventType`, and an optional opaque `entityId` (no row attributes or PII).                                                                                   | Hints still reveal **entity existence and mutation timing** (metadata side-channel). Use unguessable opaque IDs (UUIDs/ULIDs) rather than sequential integers for `entityId` and scope IDs.  |
| **Subscription authorization** | `authorizeScopes(ctx, requestedScopes)` validates tenant and resource membership on SSE connect.                                                                                            | Access revocation is **not instantaneous** across open streams; it is bounded by the relay poll interval plus hub fanout latency (to be measured in the Milestone 2 hub benchmarks).         |
| **Database reads**             | `withTenantTransaction` sets transaction-local `set_config('app.tenant_id', ..., true)` and is verified against a non-owner DB role with `FORCE ROW LEVEL SECURITY`.                        | Superusers and table owners bypass PostgreSQL RLS. Application pools must connect as a restricted non-owner role; never use `set_config(..., false)` (session-scoped) on pooled connections. |
| **Relay session connection**   | Advisory locks (`pg_try_advisory_lock`) and `LISTEN` require a dedicated session connection, separate from PgBouncer transaction-pooled app connections.                                    | Sharing a transaction-pooled connection for the relay causes silent lock leaks or dropped `LISTEN` registrations.                                                                            |
| **Slow SSE consumers**         | Server hubs bound per-connection outbound queues and evict stalled readers rather than buffering unbounded memory.                                                                          | Evicted clients reconnect with `Last-Event-ID` and catch up via snapshot-diff replay (or `resync_required` if past retention).                                                               |
| **Control events**             | Outbox rows with reserved `sinval.*` event types (e.g. `sinval.revoked`, whose `entityId` is a principal ID) are consumed by the hub. `formatSseFrame` refuses to send them as hint frames. | A custom hub that bypasses `formatSseFrame` must apply the same filter (`isControlEventType`).                                                                                               |
| **Resume cursors**             | `Last-Event-ID` is untrusted input: cursors over 4 KB are rejected before parsing, and malformed or non-monotonic snapshots raise `SinvalCursorError`.                                      | A syntactically valid cursor can still name any snapshot; the hub must filter replay by the connection's authorized tenant and scopes (`ReplayFilter`), never trust the cursor for access.   |
