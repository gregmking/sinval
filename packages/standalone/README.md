# @sinvaljs/standalone

The [sinval](https://github.com/gregmking/sinval) relay, hub and SSE route as a service, for
backends in any language. Your application keeps its own API and writes hints in its own
transactions with [`sinval_emit_hint`](https://gregmking.github.io/sinval/guides/emitting-from-sql/);
browsers get data from your API and hints from this service.

```bash
docker run -p 8080:8080 \
  -e SINVAL_DATABASE_URL=postgres://sinval_owner@db/app \
  -e SINVAL_AUTH_MODE=jwt -e SINVAL_JWKS_URL=https://auth.example.com/.well-known/jwks.json \
  -e SINVAL_ALLOWED_ORIGINS=https://app.example.com \
  ghcr.io/gregmking/sinval-standalone:0.3
```

or, with Node.js 22 or later:

```bash
npx @sinvaljs/standalone --config sinval.json
```

On start it installs or upgrades the outbox and the SQL functions (unless read-only), relays
committed hints, and serves `GET /sinval/events?scope=...` as Server-Sent Events. Run one
instance, or several with Redis or Valkey for fan-out.

## Who is connecting

Set `SINVAL_AUTH_MODE`:

- **`jwt`**: a bearer token (or a cookie, `SINVAL_JWT_COOKIE`) verified against
  `SINVAL_JWKS_URL`, with optional `SINVAL_JWT_ISSUER` and `SINVAL_JWT_AUDIENCE`. The tenant and
  principal come from claims: `SINVAL_JWT_TENANT_CLAIM` (default `tenant_id`) and
  `SINVAL_JWT_PRINCIPAL_CLAIM` (default `sub`).
- **`forward`**: the request's headers (`SINVAL_FORWARD_AUTH_HEADERS`, default
  `cookie,authorization`) are sent to `SINVAL_FORWARD_AUTH_URL` on your application, which
  answers `200 {"tenantId": "...", "principalId": "..."}`, or 401.

## Which scopes it may see

Set `SINVAL_AUTHORIZE`:

- **`sql`** (default): calls a function you define in the database, by default
  `<schema>.sinval_allowed_scopes` (`SINVAL_AUTHORIZE_FUNCTION` to change it), on the role in
  `SINVAL_AUTH_DATABASE_URL`:

  ```sql
  CREATE FUNCTION sinval_allowed_scopes(tenant text, principal text, requested text[])
  RETURNS text[] LANGUAGE sql STABLE AS $$
    SELECT coalesce(array_agg(k), '{}') FROM unnest(requested) AS k
    WHERE k IN (SELECT sinval_scope_key('project', jsonb_build_object('projectId', m.project_id))
                FROM memberships m
                WHERE m.tenant_id = tenant AND m.user_id = principal)
  $$;
  ```

- **`webhook`**: POSTs `{"principal": {...}, "requested": [...]}` to `SINVAL_AUTHORIZE_URL`
  (with `Authorization: Bearer $SINVAL_AUTHORIZE_SECRET` if set), which answers
  `{"allowed": [...]}`.

Either way, **answer from committed database state, never from a cache.** sinval registers a
connection for revocations before it authorizes it, so a revocation that commits during
authorization still applies; that only holds if authorization reads the database. A cached
answer can let a user back into a scope they just lost. The test suite runs a caching webhook as
a negative control to show it
([ADR-009](https://github.com/gregmking/sinval/blob/main/docs/adr/009-polyglot-emission-and-standalone-service.md)).

## Configuration

Environment variables win over the JSON file (`--config`), whose keys are the camelCase names in
parentheses.

| Variable                                    | Default                          | Meaning                                                                       |
| :------------------------------------------ | :------------------------------- | :---------------------------------------------------------------------------- |
| `SINVAL_DATABASE_URL` (`databaseUrl`)       | required                         | Owner role: relay, replays, partition maintenance. `DATABASE_URL` also works. |
| `SINVAL_AUTH_DATABASE_URL`                  | `SINVAL_DATABASE_URL`            | Role for the authorization function; give it only what that needs.            |
| `SINVAL_SCHEMA` (`schema`)                  | `public`                         | Schema of the outbox and functions.                                           |
| `SINVAL_REDIS_URL` (`redisUrl`)             | none                             | Redis or Valkey, to run several instances.                                    |
| `SINVAL_REDIS_STREAM_KEY`                   | `sinval:ticks`                   | Stream key, if deployments share a Redis.                                     |
| `SINVAL_PORT`, `PORT` (`port`)              | `8080`                           | Listening port. `SINVAL_HOST` (default `0.0.0.0`) for the address.            |
| `SINVAL_PATH` (`path`)                      | `/sinval/events`                 | SSE route.                                                                    |
| `SINVAL_ALLOWED_ORIGINS` (`allowedOrigins`) | none                             | Comma-separated browser origins (CORS with credentials).                      |
| `SINVAL_WAKEUP` (`wakeup`)                  | `poll`                           | `notify` for lower latency; emit with `notify_channel => 'sinval_wake'`.      |
| `SINVAL_RETENTION_MS` (`retentionMs`)       | `3600000`                        | How long reconnecting clients can resume without a full refetch.              |
| `SINVAL_READ_ONLY` (`readOnly`)             | `false`                          | Never change the schema; see below.                                           |
| `SINVAL_METRICS` (`metrics`)                | `true`                           | Serve `/metrics`.                                                             |
| `SINVAL_LOG_LEVEL` (`logLevel`)             | `info`                           | JSON logs at this level.                                                      |
| `SINVAL_SHUTDOWN_TIMEOUT_MS`                | `10000`                          | Give up on a graceful shutdown after this long.                               |
| `SINVAL_AUTH_MODE` (`principal.mode`)       | required                         | `jwt` or `forward`, above.                                                    |
| `SINVAL_AUTHORIZE` (`authorize.mode`)       | `sql`                            | `sql` or `webhook`, above.                                                    |
| `SINVAL_AUTHORIZE_FUNCTION`                 | `<schema>.sinval_allowed_scopes` | The SQL authorization function.                                               |

## Operations

- **`GET /health`**: 200 `{"ok": true, "leader": ..., "connections": ...}`, or 503 when the
  database is unreachable or the service is stopping.
- **`GET /metrics`**: Prometheus text. `sinval_connections`, `sinval_connections_opened_total`,
  `sinval_connections_closed_total{reason}` (evictions included), `sinval_replays_total{outcome}`,
  `sinval_resyncs_total`, `sinval_revocations_total`, `sinval_ticks_total`, `sinval_hints_total`,
  `sinval_relay_leader`, `sinval_relay_lag_txids` (how far the relay is behind commit),
  `sinval_partition_runway_txids`, `sinval_relay_errors_total`, and with Redis
  `sinval_fanout_fills_total{reason}`.
- **Shutdown**: on `SIGTERM` it ends the SSE streams first (clients reconnect elsewhere and
  resume exactly), then closes the server, the relay and the connections.
- **Read-only mode**: no `CREATE`, `ALTER` or partition maintenance, for a role without DDL
  rights. It refuses to start if the outbox isn't installed. Something else must keep the
  partitions topped up: another instance without read-only mode, or
  `sinval schema ensure` (from `@sinvaljs/pg`) on a schedule.
- **Several instances** need `SINVAL_REDIS_URL`: one instance's relay holds an advisory lock and
  publishes; every instance reads the stream. Without Redis, run exactly one.

## License

MIT
