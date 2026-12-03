---
title: Fastify
description: Serve the sinval SSE route from a Fastify 5 application.
---

```bash
npm install @sinvaljs/core @sinvaljs/pg @sinvaljs/server @sinvaljs/fastify pg fastify
```

A Fastify server needs four pieces: the hub, the relay, the SSE route, and hints in your writes. The
[Quick start](/sinval/quick-start/) builds all of them; its complete
[`server.ts`](https://github.com/gregmking/sinval/blob/main/examples/quickstart/server.ts) is
typechecked against the published packages in CI.

## Hub and relay

```ts
import { SinvalPgRelay, ensureSinvalSchema } from '@sinvaljs/pg';
import { SinvalHub } from '@sinvaljs/server';
import pg from 'pg';

const pool = new pg.Pool({ connectionString });
await ensureSinvalSchema(pool); // outbox, partitions and SQL functions; idempotent

const hub = new SinvalHub({
  executor: pool, // reads the outbox to replay what a reconnecting client missed
  authorizeScopes: async (principal, requested) => {
    const allowed = await scopesFor(principal); // from committed database state
    return requested.filter((key) => allowed.has(key));
  },
});

const relay = new SinvalPgRelay({
  connect: async () => {
    const client = new pg.Client({ connectionString }); // session mode, not transaction pooling
    await client.connect();
    return client;
  },
  onTick: (tick) => hub.onTick(tick),
});
await relay.start();
```

`authorizeScopes` is described in
[Tenancy and authorization](/sinval/concepts/tenancy-and-authorization/#authorizing-scopes).

## The route

```ts
import { sinvalFastify } from '@sinvaljs/fastify';

await app.register(sinvalFastify, {
  hub,
  getPrincipal: async (request) => {
    const user = await authenticate(request); // your existing auth
    return user === null ? null : { tenantId: user.tenantId, principalId: user.id };
  },
  // path: '/sinval/events' (default)
});
```

The route reads scopes from repeated `scope` query parameters and answers:

| Status | When                                    |
| :----- | :-------------------------------------- |
| 401    | `getPrincipal` returned `null`          |
| 400    | Malformed scope keys or `Last-Event-ID` |
| 403    | Any requested scope is not authorized   |
| 200    | `text/event-stream`, kept open          |

Headers set by earlier hooks, such as CORS, are kept on the stream response. For browsers on
another origin, allow credentials and the `Last-Event-ID` and `Authorization` request headers your
client sends.

## Writes

```ts
import { emitHint, withTenantTransaction } from '@sinvaljs/pg';

app.post('/projects/:projectId/tasks', async (request) => {
  const user = await authenticate(request);
  return withTenantTransaction(pool, user.tenantId, async (tx) => {
    const { rows } = await tx.query<{ id: string }>(
      'INSERT INTO tasks (tenant_id, project_id, title) VALUES ($1, $2, $3) RETURNING id',
      [user.tenantId, request.params.projectId, request.body.title],
    );
    await emitHint(tx, contract, 'task.changed', {
      tenantId: user.tenantId,
      scope: { projectId: request.params.projectId },
      entityId: rows[0]!.id,
    });
    return { id: rows[0]!.id };
  });
});
```

`emitHint` takes any `QueryExecutor` in a transaction: a `pg` client, or a Drizzle transaction
wrapped with `fromDrizzle(tx)`.

## Reads with epochs (optional)

```ts
import { setSinvalEpoch } from '@sinvaljs/fastify';
import { readSinvalEpoch } from '@sinvaljs/pg';

const { epoch } = await readSinvalEpoch(client); // inside a REPEATABLE READ transaction
return setSinvalEpoch(reply, epoch).send(rows);
```

`setSinvalEpoch` sets `X-Sinval-Epoch` and adds it to `Access-Control-Expose-Headers`. See
[Epochs](/sinval/concepts/epochs/).

## Shutting down

On `SIGTERM`, close the hub first so clients reconnect to another instance and resume, then stop
the relay and the pool:

```ts
process.on('SIGTERM', async () => {
  hub.close();
  await relay.stop();
  await app.close();
  await pool.end();
});
```
