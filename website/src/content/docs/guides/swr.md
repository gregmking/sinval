---
title: SWR
description: Revalidate SWR keys from sinval hints, with optional epoch fencing.
---

```bash
npm install @sinvaljs/core @sinvaljs/client @sinvaljs/swr swr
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
const source = new SinvalEventSource({
  url: '/sinval/events',
  scopes: [contract.encodeScope('project', { projectId })],
});
const bridge = new SinvalSWRBridge({ source });
source.start();

// Optional: fence responses by X-Sinval-Epoch.
const fetchTasks = bridge.fetcher(async ([, projectId]: readonly [string, string]) => {
  const res = await fetch(`/projects/${projectId}/tasks`);
  return { data: (await res.json()) as Task[], epoch: res.headers.get('x-sinval-epoch') };
});

function Tasks({ projectId }: { projectId: string }) {
  const { data } = useSinvalSWR(['tasks', projectId], fetchTasks, {
    sinval: sinval.deps({ scopes: [['project', { projectId }]], events: ['task.changed'] }),
  });
  // ...
}

export function App() {
  // Inside your SWRConfig, if you have one: the provider attaches to its cache.
  return (
    <SinvalSWRProvider bridge={bridge}>
      <Tasks projectId={projectId} />
    </SinvalSWRProvider>
  );
}
```

- **`useSinvalSWR(key, fetcher, { sinval, ...config })`** is `useSWR` that also registers what the
  key depends on: scopes, and optionally `events` and an `entityId`. Hints that match call
  `mutate(key)`.
- **Coalesced.** Hints are coalesced and jittered per client: a 500-row burst costs each viewer a
  few revalidations per key.
- **Epoch fencing** is opt-in per fetcher: wrap it with `bridge.fetcher` and return
  `{ data, epoch }`. An older response then never replaces newer cached data, and a concurrent one
  keeps the cached data and revalidates. `fence: false` turns the guard off. See
  [Epochs](/sinval/concepts/epochs/).
- **Revocations** clear the cached data of keys in revoked scopes, without refetching.
- **Fresh connections** revalidate keys whose data may predate the connection: all of them, or
  with fencing, those whose epoch is older.
- **Without React**, call `bridge.attach({ cache, mutate })` and `bridge.register(key, deps)`
  yourself.

A complete example is in
[`examples/swr`](https://github.com/gregmking/sinval/tree/main/examples/swr).
