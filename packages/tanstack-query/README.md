# @sinvaljs/tanstack-query

[TanStack Query](https://tanstack.com/query) integration for
[sinval](https://github.com/gregmking/sinval), for every framework: committed PostgreSQL changes
invalidate the queries that depend on them. It uses only `@tanstack/query-core`, so it works with
React, Vue, Svelte, Solid and Angular Query.

Most apps install a framework package instead, which re-exports everything here and adds hooks or
composables:

- React: [`@sinvaljs/react-query`](../react-query)
- Vue: [`@sinvaljs/vue-query`](../vue-query)
- Svelte, Solid, Angular: use this package directly with your framework's `QueryClient`.

```bash
npm install @sinvaljs/tanstack-query @sinvaljs/client @tanstack/query-core
```

```ts
import { SinvalEventSource } from '@sinvaljs/client';
import { SinvalQueryBridge, createContractHelpers } from '@sinvaljs/tanstack-query';

const sinval = createContractHelpers(contract);
const source = new SinvalEventSource({ url: '/sinval/events', scopes: [/* scope keys */] });
const bridge = new SinvalQueryBridge(queryClient, { source });
source.start();

// In any framework's query options:
const options = {
  queryKey: ['tasks', projectId],
  meta: sinval.meta({ scopes: [['project', { projectId }]], events: ['task.changed'] }),
  queryFn: bridge.queryFn(async () => {
    const res = await fetch(`/projects/${projectId}/tasks`);
    return { data: await res.json(), epoch: res.headers.get('x-sinval-epoch') };
  }),
};
```

- `meta` names the scopes (and optionally the events or entity) a query depends on.
  `createContractHelpers` checks them against the contract at compile time; `sinvalMeta({ scopes })`
  is the unchecked form.
- Hints are merged over a short window and spread out per browser, so a burst of writes costs each
  viewer a few refetches
  ([ADR-005](https://github.com/gregmking/sinval/blob/main/docs/adr/005-tanstack-query-coalescing-jitter-and-epoch-fencing.md)).
- `bridge.queryFn` and `bridge.setQueryData` use the response's `X-Sinval-Epoch` to keep an older
  response from replacing newer data.
- A revoked scope resets its queries, so data the user may no longer see does not stay on screen.
- `SinvalCutover` switches a view from a live stream to the committed rows without showing stale or
  empty data in between
  ([ADR-007](https://github.com/gregmking/sinval/blob/main/docs/adr/007-stream-to-db-cutover.md)).

Not using TanStack Query? `SinvalInvalidator` and `EpochGuard` in
[`@sinvaljs/client`](../client) are the cache-independent parts of this bridge.

## License

MIT
