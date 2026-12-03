---
title: Tenancy and authorization
description: How the hub decides who may see which scopes, and how to take access away.
---

sinval sits on your trust boundary. It trusts two inputs: the hints your transactions commit, and
the principal your own authentication returns. It does not trust the scopes a browser asks for, or
the cursor it presents.

## Principals

Every connection belongs to a principal: `{ tenantId, principalId }`. You derive it from the
request with your existing authentication (`getPrincipal`), and return `null` for a 401. Never
take the tenant from a value the client chose.

The standalone service derives it from a JWT or by forwarding the request to your app; see
[Standalone service](/sinval/guides/standalone-service/#who-is-connecting).

## Authorizing scopes

When a connection opens, the hub calls `authorizeScopes(principal, requested)` once with the scope
keys the browser asked for. Return the ones the user may see:

```ts
const hub = new SinvalHub({
  executor: pool,
  authorizeScopes: async (principal, requested) => {
    const { rows } = await pool.query<{ project_id: string }>(
      'SELECT project_id FROM project_members WHERE tenant_id = $1 AND user_id = $2',
      [principal.tenantId, principal.principalId],
    );
    const allowed = new Set(
      rows.map((r) => contract.encodeScope('project', { projectId: r.project_id })),
    );
    return requested.filter((key) => allowed.has(key));
  },
});
```

It is all or nothing: if any requested scope is denied, the connection gets a 403 (without saying
which scope), so a client never silently runs with less than it asked for.

**Answer from committed database state, not from a cache.** The hub registers a connection for
revocations _before_ it calls `authorizeScopes`, so a revocation that commits while authorization
is running still applies. That only holds if authorization reads the database. A cached answer can
let a user back into a scope they just lost; the test suite runs a caching authorizer as a negative
control to show it.

## Isolation

Scope keys are tenant-relative. The hub matches each hint by its own `tenant_id` and the
connection's current scopes, for live hints and replays alike. A forged `Last-Event-ID` can only
make a client re-read hints it is entitled to.

## Revoking access

To take a scope away from a user who is connected, emit a revocation **in the same transaction**
that changes their permissions:

```ts
await withTenantTransaction(pool, tenantId, async (tx) => {
  await tx.query('DELETE FROM project_members WHERE user_id = $1 AND project_id = $2', [
    userId,
    projectId,
  ]);
  await emitRevocation(tx, {
    tenantId,
    principalId: userId,
    scopeKey: contract.encodeScope('project', { projectId }),
  });
});
```

Or in SQL: `SELECT sinval_emit_revocation('acme', 'u_123', sinval_scope_key('project', '{"projectId": "7c4a…"}'))`.

Use `scopeKey: '*'` (`SINVAL_ALL_SCOPES`) to revoke everything the user holds in the tenant, for
example when they leave it.

Within one relay tick, every open connection of that principal drops the scope and receives a
`sinval.revoked` event; the client adapters clear the cached data for that scope. If it was the
connection's last scope, the stream closes. No hint that commits after the revocation reaches the
connection, even one from a transaction that started earlier. Because the revocation commits with
the membership change, a rolled-back change revokes nothing.

## Row-level security

Hints carry no data, so the data itself is protected by whatever protects your API. If you use
PostgreSQL row-level security, `@sinvaljs/pg` has two helpers:

- `withTenantTransaction(pool, tenantId, fn)` runs `fn` in a transaction with `app.tenant_id` set
  for that transaction only (`set_config(..., true)`), for policies such as
  `USING (tenant_id = current_setting('app.tenant_id'))`.
- `assertNonBypassRlsRole(executor)` checks at startup that the connected role is not a superuser
  and doesn't have `BYPASSRLS`, so `FORCE ROW LEVEL SECURITY` actually applies to it.

The relay and replays read the outbox with the role you give them; give the application role only
`INSERT` on the outbox. See [Deployment](/sinval/operations/deployment/#roles-and-permissions).
