# @sinvaljs/rtk-query

[Redux Toolkit Query](https://redux-toolkit.js.org/rtk-query/overview) adapter for
[sinval](https://github.com/gregmking/sinval): committed PostgreSQL changes invalidate the RTK
Query tags that depend on them. A sinval scope is a tag.

```bash
npm install @sinvaljs/rtk-query @sinvaljs/client @reduxjs/toolkit
```

```ts
import { SinvalEventSource } from '@sinvaljs/client';
import { SINVAL_TAG_TYPE, connectSinval, createSinvalTags } from '@sinvaljs/rtk-query';

const sinval = createSinvalTags(contract);

const api = createApi({
  baseQuery: fetchBaseQuery({ baseUrl: '/' }),
  tagTypes: [SINVAL_TAG_TYPE],
  endpoints: (build) => ({
    tasks: build.query<Task[], string>({
      query: (projectId) => `projects/${projectId}/tasks`,
      providesTags: (_result, _error, projectId) => [sinval.tag('project', { projectId })],
    }),
  }),
});

const source = new SinvalEventSource({ url: '/sinval/events', scopes: [/* scope keys */] });
connectSinval({ api, dispatch: store.dispatch, source });
source.start();
```

- **Tags.** `sinval.tag(scope, params)` checks the params against the contract;
  `sinvalTag(scopeKey)` takes a key you already have. Add `'Sinval'` (`SINVAL_TAG_TYPE`) to
  `tagTypes`.
- **Coalesced.** Hints are coalesced and jittered per client, then dispatched as one
  `invalidateTags` per flush: a 500-row burst costs each viewer a few refetches per endpoint, not
  500 (checked in the test suite against an adapter that invalidates per hint).
- **Revocations** invalidate the revoked scopes' tags, so those queries refetch and fail. RTK
  Query keeps the last `data` after an error: render `currentData`, or reset the API state in
  `onRevoked`.
- **Fresh connections** (first load, or a cursor the server refused) refetch every sinval-tagged
  query; `refetchOnFreshConnect: false` turns that off.

Not supported, by design of RTK Query's tags: entity and event filters (a query refetches on any
hint in its scope; use a narrower scope where that matters), and epoch fencing of responses. If
you need those, [`@sinvaljs/swr`](../swr) and [`@sinvaljs/tanstack-query`](../tanstack-query)
have them.

A complete example is in
[`examples/rtk-query`](https://github.com/gregmking/sinval/tree/main/examples/rtk-query).

## License

MIT
