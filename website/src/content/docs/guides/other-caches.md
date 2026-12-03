---
title: Other caches
description: Connect sinval hints to any client cache with SinvalInvalidator and EpochGuard.
---

The TanStack Query, RTK Query and SWR adapters are built from two cache-neutral parts in
`@sinvaljs/client`. Use them to connect sinval to Apollo, urql, a hand-written store, or anything
else that can refetch.

```bash
npm install @sinvaljs/core @sinvaljs/client
```

## SinvalInvalidator

`SinvalInvalidator` turns the hint stream into coalesced, jittered, deduplicated batches. Translate
each batch into your cache's "refetch these" call:

```ts
import { SinvalEventSource, SinvalInvalidator } from '@sinvaljs/client';

const source = new SinvalEventSource({ url: '/sinval/events', scopes });

const invalidator = new SinvalInvalidator({
  source,
  onInvalidate: (batch) => {
    for (const entry of myCache.entries()) {
      // entry.deps: { scopes: string[], events?: string[], entityId?: string }
      if (batch.affects(entry.deps)) entry.refetch();
    }
  },
  onRevoked: (scopes) => myCache.dropScopes(scopes), // clear data the user may no longer see
  onFreshConnect: () => myCache.refetchAll(), // writes between page load and subscribing
});

source.start();
```

- `batch.affects(deps)` is true if any hint in the batch matches the dependencies, or if one of
  their scopes needs a resync. `batch.hints` and `batch.resyncScopes` are there if you need them.
- Coalescing defaults to a 150 ms window plus up to 300 ms of per-client jitter (`coalesceMs`,
  `jitterMs`).
- `matchesDeps(hint, deps)` is the matching rule on its own: same scope, an allowed event type if
  `events` is given, and the same entity id if both have one.

## EpochGuard

`EpochGuard` decides whether a response may replace cached data, using its `X-Sinval-Epoch`.
Call `decide` from your fetcher, and from mutation handlers that write responses into the cache:

```ts
import { EpochGuard } from '@sinvaljs/client';

const guard = new EpochGuard<string>();

async function load(key: string) {
  const res = await fetch(urlFor(key));
  const data = await res.json();
  const decision = guard.decide(key, res.headers.get('x-sinval-epoch'), myCache.has(key), () =>
    load(key),
  );
  if (decision === 'accept') myCache.set(key, data);
}
```

- `accept`: the response is newer or equal (or nothing is cached yet); store it.
- `stale`: the cached data is strictly newer; drop the response.
- `concurrent`: neither saw the other's writes; the cached data stays, and `refetch` is called on
  the next tick, since a read that starts now sees both.

See the [API reference](/sinval/reference/api/sinvaljs/client/classes/epochguard/) for its methods,
and [Epochs](/sinval/concepts/epochs/) for what the comparison means.

## Lower level

`InvalidationCoalescer` (the timer and deduplication) and `EpochFence` (the per-key epoch store)
are exported too, for adapters that need different batching.

## Without a browser

`SinvalEventSource` runs in Node.js 22 as well, since it only needs `fetch` and Web streams. Where
there is no `document` or `window`, it skips the tab-visibility and `online` handling.
