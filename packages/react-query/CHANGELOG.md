# @sinvaljs/react-query

## 0.3.2

### Patch Changes

- 0ce9aae: Point each package's npm homepage and README links at the new documentation site,
  https://gregmking.github.io/sinval/.
- Updated dependencies [0ce9aae]
  - @sinvaljs/core@0.3.2
  - @sinvaljs/client@0.3.2
  - @sinvaljs/tanstack-query@0.3.2

## 0.3.1

### Patch Changes

- @sinvaljs/client@0.3.1
  - @sinvaljs/core@0.3.1
  - @sinvaljs/tanstack-query@0.3.1

## 0.3.0

### Patch Changes

- Updated dependencies [549cad7]
  - @sinvaljs/core@0.3.0
  - @sinvaljs/client@0.3.0
  - @sinvaljs/tanstack-query@0.3.0

## 0.2.0

### Minor Changes

- 103bcc6: sinval now works with every TanStack Query framework, and with other caches.

  - New `@sinvaljs/tanstack-query`: the bridge, the stream-to-database cutover and the contract
    helpers, built on `@tanstack/query-core` so they work with React, Vue, Svelte, Solid and Angular
    Query.
  - `@sinvaljs/react-query` re-exports it and keeps its provider and hooks. Existing imports keep
    working unchanged.
  - New `@sinvaljs/vue-query`: `SinvalPlugin`, `createSinvalBridge` (typed for Vue Query's client),
    `useSinvalStatus` and `useSinvalCutover`.
  - `@sinvaljs/client` adds `SinvalInvalidator` (coalesced, jittered invalidation batches),
    `EpochGuard` (epoch fencing with refetch on concurrent responses) and `matchesDeps`: the
    cache-independent parts of the bridge, for connecting hints to any cache.

### Patch Changes

- Updated dependencies [103bcc6]
  - @sinvaljs/client@0.2.0
  - @sinvaljs/tanstack-query@0.2.0
  - @sinvaljs/core@0.2.0
