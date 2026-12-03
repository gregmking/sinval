# @sinvaljs/vue-query

Vue bindings for [sinval](https://github.com/gregmking/sinval) with
[TanStack Query](https://tanstack.com/query/latest/docs/framework/vue/overview): committed
PostgreSQL changes invalidate the queries that depend on them. Re-exports everything from
[`@sinvaljs/tanstack-query`](../tanstack-query) and adds a plugin and composables.

```bash
npm install @sinvaljs/vue-query @sinvaljs/client @tanstack/vue-query vue
```

```ts
import { SinvalEventSource } from '@sinvaljs/client';
import { SinvalPlugin, createContractHelpers, createSinvalBridge } from '@sinvaljs/vue-query';
import { QueryClient, VueQueryPlugin, useQuery } from '@tanstack/vue-query';

const sinval = createContractHelpers(contract);
const source = new SinvalEventSource({ url: '/sinval/events', scopes: [/* scope keys */] });
const queryClient = new QueryClient();
const bridge = createSinvalBridge(queryClient, { source });
source.start();

app.use(VueQueryPlugin, { queryClient }).use(SinvalPlugin, { bridge });

// In a component's setup():
const tasks = useQuery({
  queryKey: ['tasks', projectId],
  meta: sinval.meta({ scopes: [['project', { projectId }]], events: ['task.changed'] }),
  queryFn: bridge.queryFn(async () => {
    const res = await fetch(`/projects/${projectId}/tasks`);
    return { data: await res.json(), epoch: res.headers.get('x-sinval-epoch') };
  }),
});
```

- `createSinvalBridge` is `new SinvalQueryBridge` typed for Vue Query's `QueryClient`, whose
  methods also accept refs.
- `useSinvalStatus(source)` is a read-only ref with the connection state, for a "live" indicator.
- `useSinvalCutover(() => options)` keeps a live stream (an AI response, for example) on screen
  until the committed rows are in the cache
  ([ADR-007](https://github.com/gregmking/sinval/blob/main/docs/adr/007-stream-to-db-cutover.md)).
- `provideSinvalBridge(bridge)` provides a bridge to one component subtree instead of the app.

A complete example is in [`examples/vue`](https://github.com/gregmking/sinval/tree/main/examples/vue).

## License

MIT
