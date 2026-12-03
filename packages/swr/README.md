# @sinvaljs/swr

[SWR](https://swr.vercel.app) adapter for [sinval](https://github.com/gregmking/sinval):
committed PostgreSQL changes revalidate the SWR keys that depend on them.

```bash
npm install @sinvaljs/swr @sinvaljs/client swr react
```

```tsx
import { SinvalEventSource } from '@sinvaljs/client';
import {
  SinvalSWRBridge,
  SinvalSWRProvider,
  createSinvalSWRHelpers,
  useSinvalSWR,
} from '@sinvaljs/swr';

const sinval = createSinvalSWRHelpers(contract);
const source = new SinvalEventSource({ url: '/sinval/events', scopes: [/* scope keys */] });
const bridge = new SinvalSWRBridge({ source });
source.start();

// Optional: fence responses by X-Sinval-Epoch.
const fetchTasks = bridge.fetcher(async ([, projectId]: readonly [string, string]) => {
  const res = await fetch(`/projects/${projectId}/tasks`);
  return { data: await res.json(), epoch: res.headers.get('x-sinval-epoch') };
});

function Tasks({ projectId }: { projectId: string }) {
  const { data } = useSinvalSWR(['tasks', projectId], fetchTasks, {
    sinval: sinval.deps({ scopes: [['project', { projectId }]], events: ['task.changed'] }),
  });
  // ...
}

// Inside your SWRConfig, if you have one:
<SinvalSWRProvider bridge={bridge}>
  <App />
</SinvalSWRProvider>;
```

- **`useSinvalSWR(key, fetcher, { sinval, ...config })`** is `useSWR` that also registers what
  the key depends on: scopes, and optionally `events` and an `entityId`. Hints that match call
  `mutate(key)`.
- **Coalesced.** Hints are coalesced and jittered per client: a 500-row burst costs each viewer a
  few revalidations per key, not 500 (checked in the test suite against an adapter that
  revalidates per hint).
- **Epoch fencing** (ADR-005) is opt-in per fetcher: wrap it with `bridge.fetcher` and return
  `{ data, epoch }`. An older response then never replaces newer cached data, and a concurrent
  one keeps the cached data and revalidates. `fence: false` turns the guard off.
- **Revocations** clear the cached data of keys in revoked scopes, without refetching.
- **Fresh connections** (first load, or a cursor the server refused) revalidate keys whose data
  may predate the connection: all of them, or with fencing, those whose epoch is older.
- **Without React**, call `bridge.attach({ cache, mutate })` and `bridge.register(key, deps)`
  yourself.

A complete example is in
[`examples/swr`](https://github.com/gregmking/sinval/tree/main/examples/swr).

## License

MIT
