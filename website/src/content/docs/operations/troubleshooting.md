---
title: Troubleshooting
description: Common problems and what causes them.
---

## The browser never receives hints

- **Is the relay running, and is one instance the leader?** With the standalone service, check
  `sinval_relay_leader`. In your own server, check that `relay.start()` was awaited and that
  `onError` isn't reporting a lost connection.
- **Several instances without Redis?** Only the leader's own hub gets hints. Add
  [fan-out](/sinval/guides/scaling-out/).
- **Do the scope keys match?** The browser subscribes to `contract.encodeScope(...)` and the server
  emits with the same contract (or `sinval_scope_key` in SQL, which builds the same bytes). A
  different parameter name or a number sent as a string gives a different key.
- **Same tenant?** Hints are delivered only to connections whose principal has the hint's
  `tenantId`.
- **Is a proxy buffering the stream?** Hints arriving in bursts every few seconds, or only when
  the connection closes, usually means response buffering. See
  [Deployment](/sinval/operations/deployment/#proxies-and-load-balancers).
- **Does the query declare its dependencies?** A query without sinval `meta` (or tags, or deps)
  is never invalidated.

## The connection gets a 403

`authorizeScopes` denied at least one requested scope, and authorization is all or nothing.
Request only scopes the user can see, or split them across pages. After a revocation the client
drops the revoked scopes itself, so a reconnect doesn't ask for them again.

## The connection gets a 400

The scope keys are malformed (empty, longer than 512 characters, exactly `*`, or more than 64 of
them), or the `Last-Event-ID` isn't a sinval cursor. On a refused cursor, `SinvalEventSource`
drops it, refetches everything (a resync), and reconnects fresh.

## Emits fail with "no partition of relation"

The outbox ran out of partitions: maintenance isn't running. Run `sinval schema ensure`, then make
sure some relay runs with maintenance on, or schedule the command. See
[Retention and partitions](/sinval/operations/deployment/#retention-and-partitions).

## SQL emits fail with a contract error

A [synced contract](/sinval/guides/emitting-from-sql/#check-hints-against-your-contract) rejects
event types it doesn't know, an event used with another scope, an entity id on an event without
`hasEntityId`, and parameter names the scope doesn't define. Sync again after changing the
contract.

## Responses are never fenced

- The read ran under `READ COMMITTED`, so there is no epoch. Use `REPEATABLE READ`.
- The browser is on another origin and the header isn't exposed. `setSinvalEpoch` and
  `applySinvalEpochHeader` add it to `Access-Control-Expose-Headers`; check your CORS layer
  doesn't overwrite that header.
- The fetcher returns plain data instead of `{ data, epoch }`.

## Writes fail with serialization errors

Writes under `REPEATABLE READ` (for epochs) can't both commit when they update the same row; the
second gets SQLSTATE `40001` and must retry. Retry the transaction, or leave that route's responses
unfenced.

## Too many refetches

- Check that hints are scoped narrowly enough: a query on one document shouldn't depend on the
  whole workspace scope. Use `events` and `entityId` to narrow further (not available in RTK Query).
- A `sinval_hint_on_change` trigger emits once per row; a bulk update emits thousands of hints.
  Coalescing absorbs them in the browser, but the write is slower. See
  [triggers](/sinval/guides/emitting-from-sql/#hints-without-touching-application-code-triggers).

## Reporting a bug

Open an issue on [GitHub](https://github.com/gregmking/sinval/issues). For security issues, follow
[SECURITY.md](https://github.com/gregmking/sinval/blob/main/SECURITY.md) instead.
