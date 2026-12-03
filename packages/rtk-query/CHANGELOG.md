# @sinvaljs/rtk-query

## 0.3.2

### Patch Changes

- 0ce9aae: Point each package's npm homepage and README links at the new documentation site,
  https://gregmking.github.io/sinval/.
- Updated dependencies [0ce9aae]
  - @sinvaljs/core@0.3.2
  - @sinvaljs/client@0.3.2

## 0.3.1

### Patch Changes

- a592d8e: Adapters for caches other than TanStack Query.

  - New `@sinvaljs/rtk-query`: a sinval scope is an RTK Query tag (`sinval.tag('project', { projectId })`
    in `providesTags`); `connectSinval` dispatches one `invalidateTags` per coalesced flush.
  - New `@sinvaljs/swr`: `useSinvalSWR(key, fetcher, { sinval: deps })` registers what a key depends
    on, and matching hints revalidate it. `bridge.fetcher` adds epoch fencing.

  Both keep the burst bound (I-6 b): checked through each adapter against a negative control that
  translates every hint. SWR's fencing passes the I-6 a test, with its negative control.

- @sinvaljs/client@0.3.1
  - @sinvaljs/core@0.3.1
