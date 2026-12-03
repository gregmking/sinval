# @sinvaljs/react-query

React bindings for [sinval](https://github.com/gregmking/sinval) with
[TanStack Query](https://tanstack.com/query): committed PostgreSQL changes invalidate the queries
that depend on them. Re-exports everything from [`@sinvaljs/tanstack-query`](../tanstack-query)
(the framework-neutral bridge) and adds a provider and hooks.

```bash
npm install @sinvaljs/react-query @sinvaljs/client @tanstack/react-query react
```

```tsx
import { SinvalEventSource } from '@sinvaljs/client';
import { SinvalProvider, SinvalQueryBridge, createContractHelpers } from '@sinvaljs/react-query';

const sinval = createContractHelpers(contract);
const source = new SinvalEventSource({ url: '/sinval/events', scopes: [/* scope keys */] });
const bridge = new SinvalQueryBridge(queryClient, { source });
source.start();

function Tasks({ projectId }: { projectId: string }) {
  const tasks = useQuery({
    queryKey: ['tasks', projectId],
    meta: sinval.meta({ scopes: [['project', { projectId }]], events: ['task.changed'] }),
    queryFn: bridge.queryFn(async () => {
      const res = await fetch(`/projects/${projectId}/tasks`);
      return { data: await res.json(), epoch: res.headers.get('x-sinval-epoch') };
    }),
  });
  // ...
}

<QueryClientProvider client={queryClient}>
  <SinvalProvider bridge={bridge}>{/* app */}</SinvalProvider>
</QueryClientProvider>;
```

- `meta` names the scopes (and optionally the events or entity) a query depends on.
  `createContractHelpers` checks scope names, parameters and events against the contract at compile
  time; `sinvalMeta({ scopes })` is the unchecked form.
- Hints are merged over a short window and the refetch is delayed by a random amount per browser,
  so a burst of writes costs each viewer a few refetches, and many viewers do not refetch at the
  same instant
  ([ADR-005](https://github.com/gregmking/sinval/blob/main/docs/adr/005-tanstack-query-coalescing-jitter-and-epoch-fencing.md)).
- `bridge.queryFn` and `bridge.setQueryData` use the response's `X-Sinval-Epoch` to keep an older
  response from replacing newer data.
- A revoked scope resets its queries, so data the user may no longer see does not stay on screen.
- `useSinvalCutover` switches a view from a live stream (an AI response, for example) to the
  committed rows without showing stale or empty data in between
  ([ADR-007](https://github.com/gregmking/sinval/blob/main/docs/adr/007-stream-to-db-cutover.md)).
  `useSinvalStatus(source)` gives the connection state for a "live" indicator.

See the [quick start](https://github.com/gregmking/sinval/blob/main/docs/quickstart.md).

## License

MIT
