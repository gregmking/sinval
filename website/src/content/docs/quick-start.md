---
title: Quick start
description: Build a task list that refetches in every open browser when anyone adds a task.
---

A task list that refetches in every open browser when any user adds a task. It takes about five
minutes with a PostgreSQL 14+ database at hand. The complete code is in
[`examples/quickstart`](https://github.com/gregmking/sinval/tree/main/examples/quickstart); CI typechecks it against the published packages
on every change.

What sinval does here: when a transaction that adds a task commits, every browser subscribed to
that project gets a small hint (`task.changed` in project `…`) over Server-Sent Events, and
TanStack Query refetches the task list through your normal HTTP route. The hint carries no row
data, so reads still go through your API and its authorization.

## 1. Install

Server:

```bash
npm install @sinvaljs/core @sinvaljs/pg @sinvaljs/server @sinvaljs/fastify pg fastify zod
```

Browser:

```bash
npm install @sinvaljs/core @sinvaljs/client @sinvaljs/react-query @tanstack/react-query react
```

Using Vue? Install `@sinvaljs/vue-query @tanstack/vue-query vue` instead; the browser code is in
[`examples/vue`](https://github.com/gregmking/sinval/tree/main/examples/vue). Svelte, Solid and Angular Query work with
`@sinvaljs/tanstack-query`, the framework-neutral bridge; see
[TanStack Query](/sinval/guides/tanstack-query/).

The packages are ESM only. The server packages need Node.js 22 or later.

## 2. Define a contract

The contract is shared by the server and the browser. Scopes are what a browser subscribes to;
events are the hints the server emits. Scope parameters are validated by any synchronous
[Standard Schema](https://standardschema.dev) library (Zod, Valibot, ArkType, ...).

```ts
// contract.ts
import { defineSinvalContract } from '@sinvaljs/core';
import { z } from 'zod';

export const contract = defineSinvalContract({
  scopes: {
    project: z.object({ projectId: z.string().uuid() }),
  },
  events: {
    'task.changed': { scope: 'project', hasEntityId: true },
  },
});
```

A scope key is a plain string such as `project:projectId=7c4a…`; `contract.encodeScope(...)`
builds and validates it.

## 3. Create the tables

Your tables ([`schema.sql`](https://github.com/gregmking/sinval/blob/main/examples/quickstart/schema.sql)):

```sql
CREATE TABLE project_members (
  tenant_id text NOT NULL, user_id text NOT NULL, project_id uuid NOT NULL,
  PRIMARY KEY (tenant_id, user_id, project_id)
);
CREATE TABLE tasks (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  tenant_id text NOT NULL, project_id uuid NOT NULL,
  title text NOT NULL, done boolean NOT NULL DEFAULT false
);
```

sinval's own outbox is created by `ensureSinvalSchema(pool)` (next step). It is idempotent, so
you can call it at startup or from your migration step.

## 4. The server

The full file is [`server.ts`](https://github.com/gregmking/sinval/blob/main/examples/quickstart/server.ts). It has four parts.

**The hub** holds open SSE connections. It calls `authorizeScopes` once per connection with the
scope keys the browser asked for, and you return the ones the user may see:

```ts
const hub = new SinvalHub({
  executor: pool,
  authorizeScopes: async (principal, requested) => {
    const { rows } = await pool.query<{ project_id: string }>(
      'SELECT project_id FROM project_members WHERE tenant_id = $1 AND user_id = $2',
      [principal.tenantId, principal.principalId],
    );
    const allowed = new Set(
      rows.map((row) => contract.encodeScope('project', { projectId: row.project_id })),
    );
    return requested.filter((key) => allowed.has(key));
  },
});
```

The request is all or nothing: if any requested scope is not allowed, the connection gets a 403.
To take access away from a connected user later, call `emitRevocation(tx, ...)` in the
transaction that removes the membership.

**The relay** reads committed hints from the outbox and passes them to the hub. Give it a
dedicated session-mode connection (not one behind a transaction-pooling PgBouncer). With several
server instances, all of them can run a relay: an advisory lock elects one leader, and
[`@sinvaljs/broker-redis`](/sinval/guides/scaling-out/) fans its ticks out to the others.

```ts
const relay = new SinvalPgRelay({
  connect: async () => {
    const client = new pg.Client({ connectionString });
    await client.connect();
    return client;
  },
  onTick: (tick) => {
    hub.onTick(tick);
  },
});
await relay.start();
```

**The SSE route** comes from `@sinvaljs/fastify`. `getPrincipal` is your existing authentication;
return `null` for a 401.

```ts
await app.register(sinvalFastify, { hub, getPrincipal: authenticate });
```

On Hono, Next.js route handlers, Bun or Deno, use `createSinvalHandler` from `@sinvaljs/server`
instead ([Web handler](/sinval/guides/web-handler/)); it takes the same options and returns a `(request: Request) => Promise<Response>`.

**Writes** emit a hint inside the same transaction. If the transaction rolls back, there is no
hint; if it commits, the hint is delivered, even if the server crashes right after the commit.

```ts
return withTenantTransaction(pool, user.tenantId, async (tx) => {
  const { rows } = await tx.query<{ id: string }>(
    'INSERT INTO tasks (tenant_id, project_id, title) VALUES ($1, $2, $3) RETURNING id',
    [user.tenantId, projectId, request.body.title],
  );
  await emitHint(tx, contract, 'task.changed', {
    tenantId: user.tenantId,
    scope: { projectId },
    entityId: rows[0]!.id,
  });
  return { id: rows[0]!.id };
});
```

Reads are ordinary routes. The example reads under `REPEATABLE READ` and adds the response's
snapshot as an `X-Sinval-Epoch` header (`readSinvalEpoch` and `setSinvalEpoch`), so the browser
can tell an older response from a newer one. Epochs are optional; without them everything else
still works.

## 5. The browser

The full file is [`client.tsx`](https://github.com/gregmking/sinval/blob/main/examples/quickstart/client.tsx).

```ts
const sinval = createContractHelpers(contract);
const projectScope = sinval.scope('project', { projectId });

const source = new SinvalEventSource({
  url: '/sinval/events',
  scopes: [projectScope],
  headers: () => ({ authorization: `Bearer ${getToken()}` }),
});
const bridge = new SinvalQueryBridge(queryClient, { source });
source.start();
```

`SinvalEventSource` is a fetch-based SSE client, so it can send any header; it reconnects with
jittered backoff, resumes from the last event it saw, and disconnects while the tab has been
hidden for a while.
`SinvalQueryBridge` turns hints into `invalidateQueries` calls, merged over a short window and
spread out per browser so that a burst of writes costs each viewer a few refetches rather than one
per row.

Each query says which hints invalidate it through `meta`, checked against the contract at
compile time:

```tsx
const tasks = useQuery({
  queryKey: ['tasks', projectId],
  meta: sinval.meta({ scopes: [['project', { projectId }]], events: ['task.changed'] }),
  queryFn: bridge.queryFn(async () => {
    const res = await fetch(`/projects/${projectId}/tasks`);
    return { data: await res.json(), epoch: res.headers.get('x-sinval-epoch') };
  }),
});
```

`bridge.queryFn` uses the epoch to keep a slow, older response from overwriting newer data. A
plain `queryFn` works too.

### Not using TanStack Query

- **RTK Query:** [`@sinvaljs/rtk-query`](/sinval/guides/rtk-query/). A scope is a tag:
  `providesTags: [sinval.tag('project', { projectId })]`.
- **SWR:** [`@sinvaljs/swr`](/sinval/guides/swr/). `useSinvalSWR(key, fetcher, { sinval: deps })`.
- **Anything else:** `SinvalInvalidator` from `@sinvaljs/client` turns the hint stream into
  coalesced, jittered batches; translate each into your cache's "refetch these" call:

  ```ts
  const invalidator = new SinvalInvalidator({
    source,
    onInvalidate: (batch) => {
      for (const entry of myCache.entries()) {
        if (batch.affects(entry.deps)) entry.refetch(); // entry.deps: { scopes, events?, entityId? }
      }
    },
    onRevoked: (scopes) => myCache.dropScopes(scopes),
  });
  ```

  `EpochGuard` fences responses by epoch the same way. See [Other caches](/sinval/guides/other-caches/).

## 6. Try it

Start the server with `DATABASE_URL` set, add a membership row, and open the stream:

```bash
psql "$DATABASE_URL" -c "INSERT INTO project_members VALUES ('demo', 'alice', '7c4a2a52-3d8e-4f43-9f0e-8b1a7f1a2b3c')"

curl -N -H 'x-demo-user: alice' \
  'http://localhost:3000/sinval/events?scope=project:projectId=7c4a2a52-3d8e-4f43-9f0e-8b1a7f1a2b3c'
```

In another terminal, add a task:

```bash
curl -X POST -H 'x-demo-user: alice' -H 'content-type: application/json' \
  -d '{"title":"Write the docs"}' \
  http://localhost:3000/projects/7c4a2a52-3d8e-4f43-9f0e-8b1a7f1a2b3c/tasks
```

The first terminal prints a hint frame once the relay's next tick picks up the commit (it polls
every 25 to 250 ms):

```text
id: v1:756:756:
event: hint
data: {"scopeKey":"project:projectId=7c4a2a52-3d8e-4f43-9f0e-8b1a7f1a2b3c","eventType":"task.changed","entityId":"347e033a-…"}
```

The `id` is a resume cursor (a PostgreSQL snapshot): a client that reconnects with it as
`Last-Event-ID` gets exactly what it missed. A user with no access to the project gets a 403
instead of a stream.

## Next

- Row-level security: `withTenantTransaction` sets `app.tenant_id` for the transaction, and
  `assertNonBypassRlsRole` checks at startup that your application role cannot bypass
  `FORCE ROW LEVEL SECURITY`. See [Tenancy and authorization](/sinval/concepts/tenancy-and-authorization/).
- Several server instances: [Scaling out](/sinval/guides/scaling-out/).
- Handing a streamed AI response over to the committed rows without a flicker:
  [Streams to committed rows](/sinval/guides/streams-to-committed-rows/).
- Before production: the [deployment checklist](/sinval/operations/deployment/).
- Why it is built this way, and what is tested: [Guarantees and verification](/sinval/concepts/guarantees/) and the [design records](/sinval/design/).
