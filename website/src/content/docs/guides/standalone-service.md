---
title: Standalone service
description: Run the relay, hub and SSE route as a service beside a backend in any language.
---

`@sinvaljs/standalone` is the relay, the hub and the SSE route as one service. Your application
keeps its own API and writes hints in its own transactions with
[`sinval_emit_hint`](/sinval/guides/emitting-from-sql/); browsers get data from your API and hints
from this service.

```text
browser ──── /projects/…, /tasks/… ───▶ your app ──┐
   │                                      ▲        │ UPDATE tasks …;
   │                                      │ whoami │ SELECT sinval_emit_hint(…)
   └──── /sinval/events?scope=… ──▶ sinval-standalone ◀┴─ PostgreSQL
```

## Run it

As a container:

```bash
docker run -p 8080:8080 \
  -e SINVAL_DATABASE_URL=postgres://sinval_owner@db/app \
  -e SINVAL_AUTH_MODE=jwt -e SINVAL_JWKS_URL=https://auth.example.com/.well-known/jwks.json \
  -e SINVAL_ALLOWED_ORIGINS=https://app.example.com \
  ghcr.io/gregmking/sinval-standalone:0.3
```

Or with Node.js 22 or later:

```bash
npx @sinvaljs/standalone --config sinval.json
```

On start it installs or upgrades the outbox and the SQL functions (unless
[read-only](#read-only-mode)), relays committed hints, and serves
`GET /sinval/events?scope=...` as Server-Sent Events. Image tags follow the npm version: `0.3.1`,
`0.3`, and so on.

Every setting is in the [configuration reference](/sinval/reference/standalone-configuration/).
Environment variables win over the JSON file.

## Who is connecting

`SINVAL_AUTH_MODE` decides how the service finds the principal (`{ tenantId, principalId }`):

- **`jwt`**: a bearer token (or a cookie named by `SINVAL_JWT_COOKIE`) verified against
  `SINVAL_JWKS_URL`, optionally checking `SINVAL_JWT_ISSUER` and `SINVAL_JWT_AUDIENCE`. The tenant
  and principal come from the claims named by `SINVAL_JWT_TENANT_CLAIM` (default `tenant_id`) and
  `SINVAL_JWT_PRINCIPAL_CLAIM` (default `sub`).
- **`forward`**: the request's headers (`SINVAL_FORWARD_AUTH_HEADERS`, default
  `cookie,authorization`) are sent to `SINVAL_FORWARD_AUTH_URL` on your application, which answers
  `200 {"tenantId": "...", "principalId": "..."}`, or 401. Use this to reuse your app's session.

## Which scopes they may see

`SINVAL_AUTHORIZE` decides how requested scopes are checked:

- **`sql`** (default): calls a function you define in the database, by default
  `<schema>.sinval_allowed_scopes` (change it with `SINVAL_AUTHORIZE_FUNCTION`), as the role in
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

- **`webhook`**: POSTs `{"principal": {...}, "requested": [...]}` to `SINVAL_AUTHORIZE_URL` (with
  `Authorization: Bearer $SINVAL_AUTHORIZE_SECRET` if set), which answers `{"allowed": [...]}`.

Either way, **answer from committed database state, never from a cache.** See
[Tenancy and authorization](/sinval/concepts/tenancy-and-authorization/#authorizing-scopes) for why.

## Browsers on another origin

Serving your app and the service from one origin (a reverse proxy routing `/sinval/` to the
service) is simplest: the client code needs no changes and cookies just work. On separate origins,
set `SINVAL_ALLOWED_ORIGINS` and point `SinvalEventSource`'s `url` at the service.

If a proxy sits in front, make sure it doesn't buffer the response (the service sends
`x-accel-buffering: no` for nginx) and that its idle timeout is longer than the 15-second
heartbeat.

## Several instances

Without Redis, run **exactly one** instance. With `SINVAL_REDIS_URL` set, run as many as you like:
one instance's relay holds the advisory lock and publishes each tick to a Redis or Valkey stream,
and every instance reads it. See [Scaling out](/sinval/guides/scaling-out/).

## Read-only mode

`SINVAL_READ_ONLY=true` makes the service never run `CREATE`, `ALTER` or partition maintenance, for
a role without DDL rights. It refuses to start if the outbox isn't installed. Something else must
then keep the partitions topped up: another instance without read-only mode, or
`sinval schema ensure` (from `@sinvaljs/pg`) on a schedule. If partitions run out, every
`sinval_emit_hint` call fails, and with it your transaction.

## Health, metrics and shutdown

- `GET /health` answers 200 `{"ok": true, "leader": ..., "connections": ...}`, or 503 when the
  database is unreachable or the service is stopping.
- `GET /metrics` serves Prometheus text; see [Monitoring](/sinval/operations/monitoring/).
- On `SIGTERM` it ends the SSE streams first (clients reconnect elsewhere and resume exactly), then
  closes the server, the relay and the connections, giving up after `SINVAL_SHUTDOWN_TIMEOUT_MS`.

## Examples

[`examples/polyglot`](https://github.com/gregmking/sinval/tree/main/examples/polyglot) has the
same small API in Django REST Framework and in Go with pgx, with the standalone service serving the
hints and forward auth through a `/whoami` route. CI runs both end to end on every change.
