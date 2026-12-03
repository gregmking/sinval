---
title: RTK Query
description: Invalidate Redux Toolkit Query tags from sinval hints.
---

```bash
npm install @sinvaljs/core @sinvaljs/client @sinvaljs/rtk-query @reduxjs/toolkit
```

A sinval scope is an RTK Query tag. Queries provide the tags of the scopes they depend on, and
`connectSinval` dispatches `invalidateTags` for the scopes in each coalesced batch of hints.

```ts
import { SinvalEventSource } from '@sinvaljs/client';
import { SINVAL_TAG_TYPE, connectSinval, createSinvalTags } from '@sinvaljs/rtk-query';
import { configureStore } from '@reduxjs/toolkit';
import { createApi, fetchBaseQuery } from '@reduxjs/toolkit/query/react';

const sinval = createSinvalTags(contract);

const api = createApi({
  baseQuery: fetchBaseQuery({ baseUrl: '/' }),
  tagTypes: [SINVAL_TAG_TYPE], // 'Sinval'
  endpoints: (build) => ({
    tasks: build.query<Task[], string>({
      query: (projectId) => `projects/${projectId}/tasks`,
      providesTags: (_result, _error, projectId) => [sinval.tag('project', { projectId })],
    }),
  }),
});

const store = configureStore({
  reducer: { [api.reducerPath]: api.reducer },
  middleware: (getDefault) => getDefault().concat(api.middleware),
});

const source = new SinvalEventSource({
  url: '/sinval/events',
  scopes: [contract.encodeScope('project', { projectId })],
});
connectSinval({ api, dispatch: store.dispatch, source });
source.start();
```

- **Tags.** `sinval.tag(scope, params)` checks the parameters against the contract;
  `sinvalTag(scopeKey)` takes a key you already have.
- **Coalesced.** Hints are coalesced and jittered per client, then dispatched as one
  `invalidateTags` per flush: a 500-row burst costs each viewer a few refetches per endpoint.
- **Revocations** invalidate the revoked scopes' tags, so those queries refetch and fail. RTK
  Query keeps the last `data` after an error, so render `currentData` instead, or reset the API
  state in `onRevoked`.
- **Fresh connections** refetch every sinval-tagged query; `refetchOnFreshConnect: false` turns
  that off.

## Limits

RTK Query's tags can't express two things the other adapters have:

- **Event and entity filters.** A query refetches on any hint in its scope. Where that matters,
  use a narrower scope (one per document rather than per project, for example).
- **Epoch fencing.** Responses are not compared by epoch.

If you need those, the [SWR](/sinval/guides/swr/) and [TanStack Query](/sinval/guides/tanstack-query/)
adapters have them.

A complete example is in
[`examples/rtk-query`](https://github.com/gregmking/sinval/tree/main/examples/rtk-query).
