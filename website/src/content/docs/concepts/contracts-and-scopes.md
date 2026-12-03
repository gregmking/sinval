---
title: Contracts and scopes
description: Define what browsers subscribe to and which hints the server emits.
---

A **contract** is the list of scopes and events your application uses. It lives in a module that
both the server and the browser import, so a typo in a scope name or parameter fails at compile
time on both sides.

```ts
// contract.ts
import { defineSinvalContract } from '@sinvaljs/core';
import { z } from 'zod';

export const contract = defineSinvalContract({
  scopes: {
    project: z.object({ projectId: z.string().uuid() }),
    workspace: z.object({ workspaceId: z.string().uuid() }),
  },
  events: {
    'task.changed': { scope: 'project', hasEntityId: true },
    'project.renamed': { scope: 'project' },
    'member.changed': { scope: 'workspace', hasEntityId: true },
  },
});
```

Scope parameters are validated by any synchronous [Standard Schema](https://standardschema.dev)
library: Zod, Valibot, ArkType, and others.

## Scopes

A scope is what a browser subscribes to, and the unit of authorization: a project, a workspace,
a document, an agent run. Pick scopes that match how your UI and your permissions are shaped. A
user who can see a project can see all its tasks, so `project` is a good scope for tasks.

A **scope key** is the string form of a scope with its parameters:

```ts
contract.encodeScope('project', { projectId: '7c4a…' }); // 'project:projectId=7c4a…'
```

Keys are tenant-relative. `project:projectId=1` in tenant A and in tenant B are unrelated, and the
hub never delivers a hint across tenants even when the keys are identical.

The encoding is deterministic: parameters are sorted by name and percent-encoded. Values may be
strings, booleans, or integers up to 2⁵³ − 1. The SQL function `sinval_scope_key` builds the same
bytes, checked against shared test vectors published in
[`@sinvaljs/core/conformance/scope-key-vectors.json`](https://github.com/gregmking/sinval/blob/main/packages/core/conformance/scope-key-vectors.json).

A connection may hold up to 64 scopes (`maxScopesPerConnection` on the hub).

## Events

An event type names what changed, such as `task.changed`. Each event belongs to one scope.
`hasEntityId: true` lets a hint carry the id of the changed entity, so a query that shows one task
can ignore hints about other tasks in the same project.

Event types starting with `sinval.` are reserved for control events such as revocations.

## Hints

A hint is one scope key, one event type and at most one entity id:

```json
{ "scopeKey": "project:projectId=7c4a…", "eventType": "task.changed", "entityId": "347e…" }
```

It never carries row data. That is deliberate (see
[ADR-001](https://github.com/gregmking/sinval/blob/main/docs/adr/001-contentless-invalidation-first.md)):

- a hint can't leak a field the user may not read, because reads go through your API;
- there is no second copy of your access rules to keep in sync;
- a burst of writes collapses into a few refetches instead of a stream of payloads.

The cost is a round trip per refetch, which coalescing keeps small.

## Matching queries to hints

In the browser, each query declares what it depends on: scopes, and optionally event types and an
entity id. With TanStack Query:

```ts
const sinval = createContractHelpers(contract);

useQuery({
  queryKey: ['task', taskId],
  meta: sinval.meta({
    scopes: [['project', { projectId }]],
    events: ['task.changed'],
    entityId: taskId,
  }),
  queryFn: () => fetchTask(taskId),
});
```

A hint invalidates a query if its scope is one of the query's scopes, and, where given, its event
type is listed and its entity id matches. A hint with no entity id matches every query in its
scope.
