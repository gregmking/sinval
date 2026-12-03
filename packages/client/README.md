# @sinvaljs/client

The browser (and Node.js) client for [sinval](https://github.com/gregmking/sinval). Framework
independent; for TanStack Query, use
[`@sinvaljs/react-query`](https://www.npmjs.com/package/@sinvaljs/react-query) on top of it.

```bash
npm install @sinvaljs/client
```

```ts
import { SinvalEventSource } from '@sinvaljs/client';

const source = new SinvalEventSource({
  url: '/sinval/events',
  scopes: [contract.encodeScope('project', { projectId })],
  headers: async () => ({ authorization: `Bearer ${await getToken()}` }),
});
source.on('hint', (hint) => console.log(hint.eventType, hint.scopeKey, hint.entityId));
source.on('resync', ({ scopes }) => refetchEverythingIn(scopes));
source.on('revoked', (scopes) => dropDataFor(scopes));
source.start();
```

`SinvalEventSource` reads the stream with `fetch`, so unlike `EventSource` it can send any header.
It:

- refreshes credentials on a 401 (`onUnauthorized`) and stops on a 403;
- reconnects with decorrelated-jitter backoff and resumes from the last cursor it received;
- treats a silent connection as dead (heartbeat watchdog);
- disconnects after the tab has been hidden for a while (5 minutes by default) and catches up when
  it is visible again;
- changes scopes in place with `setScopes`.

Also exported, for connecting hints to any cache:

- `SinvalInvalidator` turns hints into coalesced, jittered, deduplicated batches. Give it an
  `onInvalidate(batch)` that refetches whatever `batch.affects(deps)` says is affected, plus
  `onRevoked` and `onFreshConnect`.
- `EpochGuard` decides whether a response may replace cached data, using its `X-Sinval-Epoch`,
  and asks for a refetch when the two are concurrent.
- The building blocks underneath: `InvalidationCoalescer`, `EpochFence` and `matchesDeps`.

The TanStack Query bridge ([`@sinvaljs/tanstack-query`](../tanstack-query)) is built from these.

## License

MIT
