---
title: Standalone configuration
description: Every setting of @sinvaljs/standalone, with its default.
---

Settings come from environment variables and, optionally, a JSON file passed with `--config`.
Environment variables win. File keys are shown in parentheses; `principal.*` and `authorize.*` are
nested objects.

## Database and schema

| Variable (file key)                            | Default               | Meaning                                                                                           |
| :--------------------------------------------- | :-------------------- | :------------------------------------------------------------------------------------------------ |
| `SINVAL_DATABASE_URL` (`databaseUrl`)          | required              | Owner role: relay, replays, partition maintenance. `DATABASE_URL` also works.                     |
| `SINVAL_AUTH_DATABASE_URL` (`authDatabaseUrl`) | `SINVAL_DATABASE_URL` | Role for the SQL authorization function. Give it only what that function needs.                   |
| `SINVAL_SCHEMA` (`schema`)                     | `public`              | Schema of the outbox and the SQL functions.                                                       |
| `SINVAL_READ_ONLY` (`readOnly`)                | `false`               | Never change the schema; see [read-only mode](/sinval/guides/standalone-service/#read-only-mode). |
| `SINVAL_RETENTION_MS` (`retentionMs`)          | `3600000` (1 hour)    | How long reconnecting clients can resume without a full refetch.                                  |
| `SINVAL_TXID_SPAN` (`txidSpan`)                | `1000000`             | Transaction ids per outbox partition.                                                             |

## Relay and fan-out

| Variable (file key)                          | Default        | Meaning                                                                              |
| :------------------------------------------- | :------------- | :----------------------------------------------------------------------------------- |
| `SINVAL_WAKEUP` (`wakeup`)                   | `poll`         | `poll`, or `notify` for lower latency (emit with `notify_channel => 'sinval_wake'`). |
| `SINVAL_NOTIFY_CHANNEL` (`notifyChannel`)    | `sinval_wake`  | Channel for `notify` wakeups.                                                        |
| `SINVAL_REDIS_URL` (`redisUrl`)              | none           | Redis or Valkey, to run several instances.                                           |
| `SINVAL_REDIS_STREAM_KEY` (`redisStreamKey`) | `sinval:ticks` | Stream key, if deployments share a Redis.                                            |

## HTTP

| Variable (file key)                                           | Default          | Meaning                                                  |
| :------------------------------------------------------------ | :--------------- | :------------------------------------------------------- |
| `SINVAL_PORT`, `PORT` (`port`)                                | `8080`           | Listening port.                                          |
| `SINVAL_HOST` (`host`)                                        | `0.0.0.0`        | Listening address.                                       |
| `SINVAL_PATH` (`path`)                                        | `/sinval/events` | SSE route.                                               |
| `SINVAL_ALLOWED_ORIGINS` (`allowedOrigins`)                   | none             | Comma-separated browser origins (CORS with credentials). |
| `SINVAL_HEARTBEAT_MS` (`heartbeatMs`)                         | `15000`          | Keep-alive interval on open streams.                     |
| `SINVAL_MAX_SCOPES_PER_CONNECTION` (`maxScopesPerConnection`) | `64`             | Scopes one connection may request.                       |
| `SINVAL_METRICS` (`metrics`)                                  | `true`           | Serve `/metrics`.                                        |
| `SINVAL_LOG_LEVEL` (`logLevel`)                               | `info`           | JSON log level.                                          |
| `SINVAL_SHUTDOWN_TIMEOUT_MS` (`shutdownTimeoutMs`)            | `10000`          | Give up on a graceful shutdown after this long.          |

## Principal: who is connecting

| Variable (file key)                                       | Default                | Meaning                                                            |
| :-------------------------------------------------------- | :--------------------- | :----------------------------------------------------------------- |
| `SINVAL_AUTH_MODE` (`principal.mode`)                     | required               | `jwt` or `forward`.                                                |
| `SINVAL_JWKS_URL` (`principal.jwksUrl`)                   | required for `jwt`     | JSON Web Key Set used to verify tokens.                            |
| `SINVAL_JWT_ISSUER` (`principal.issuer`)                  | none                   | Required `iss`, if set.                                            |
| `SINVAL_JWT_AUDIENCE` (`principal.audience`)              | none                   | Required `aud`, if set.                                            |
| `SINVAL_JWT_COOKIE` (`principal.cookie`)                  | none                   | Read the token from this cookie instead of `Authorization`.        |
| `SINVAL_JWT_TENANT_CLAIM` (`principal.tenantClaim`)       | `tenant_id`            | Claim holding the tenant id.                                       |
| `SINVAL_JWT_PRINCIPAL_CLAIM` (`principal.principalClaim`) | `sub`                  | Claim holding the principal id.                                    |
| `SINVAL_FORWARD_AUTH_URL` (`principal.url`)               | required for `forward` | Your app's endpoint that answers `{tenantId, principalId}` or 401. |
| `SINVAL_FORWARD_AUTH_HEADERS` (`principal.headers`)       | `cookie,authorization` | Request headers forwarded to it.                                   |
| `SINVAL_FORWARD_AUTH_TIMEOUT_MS` (`principal.timeoutMs`)  | `5000`                 | Timeout for the forward-auth request.                              |

## Authorization: which scopes

| Variable (file key)                                   | Default                          | Meaning                                                                        |
| :---------------------------------------------------- | :------------------------------- | :----------------------------------------------------------------------------- |
| `SINVAL_AUTHORIZE` (`authorize.mode`)                 | `sql`                            | `sql` or `webhook`.                                                            |
| `SINVAL_AUTHORIZE_FUNCTION` (`authorize.function`)    | `<schema>.sinval_allowed_scopes` | SQL function `(tenant text, principal text, requested text[]) RETURNS text[]`. |
| `SINVAL_AUTHORIZE_URL` (`authorize.url`)              | required for `webhook`           | Receives `{"principal", "requested"}`, answers `{"allowed"}`.                  |
| `SINVAL_AUTHORIZE_SECRET` (`authorize.secret`)        | none                             | Sent as `Authorization: Bearer ...` to the webhook.                            |
| `SINVAL_AUTHORIZE_TIMEOUT_MS` (`authorize.timeoutMs`) | `5000`                           | Timeout for the webhook.                                                       |

## Example file

```json
{
  "databaseUrl": "postgres://sinval_owner@db/app",
  "allowedOrigins": ["https://app.example.com"],
  "wakeup": "notify",
  "redisUrl": "redis://valkey:6379",
  "principal": {
    "mode": "jwt",
    "jwksUrl": "https://auth.example.com/.well-known/jwks.json",
    "audience": "app"
  },
  "authorize": { "mode": "sql" }
}
```

Keep secrets such as database passwords and `SINVAL_AUTHORIZE_SECRET` in environment variables
rather than in the file.
