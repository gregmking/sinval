# @sinvaljs/pg

## 0.3.2

### Patch Changes

- 0ce9aae: Point each package's npm homepage and README links at the new documentation site,
  https://gregmking.github.io/sinval/.
- Updated dependencies [0ce9aae]
  - @sinvaljs/core@0.3.2

## 0.3.1

### Patch Changes

- @sinvaljs/core@0.3.1

## 0.3.0

### Minor Changes

- 549cad7: Emit hints from any backend language, in SQL (ADR-009).

  - `ensureSinvalSchema` installs `sinval_emit_hint`, `sinval_emit_revocation`, `sinval_scope_key`
    and `sinval_hint_on_change` (a row trigger that emits on every change) beside the outbox. Scope
    keys built in SQL match `encodeScopeKey` exactly, including ordering and encoding of non-ASCII
    parameter names.
  - New `sinval` CLI in `@sinvaljs/pg`: `sinval schema ensure`, and `sinval contract sync`, which
    writes a contract's scopes and events to the database (`syncSinvalContract` in TypeScript) so
    `sinval_emit_hint` rejects unknown events, scopes and parameter names.
  - `@sinvaljs/core` ships the scope-key conformance vectors as
    `@sinvaljs/core/conformance/scope-key-vectors.json`, for implementations in other languages.

- 8abdf1c: Run sinval beside a backend in any language (ADR-009).

  - New `@sinvaljs/standalone`: the relay, the hub and the SSE route as a service, from npm
    (`npx @sinvaljs/standalone`) or as the image `ghcr.io/gregmking/sinval-standalone`. It
    identifies users by JWT or by asking your app (forward auth), authorizes scopes with an SQL
    function or a webhook, and serves `/health` and Prometheus `/metrics`. Several instances share
    work through Redis or Valkey.
  - `@sinvaljs/pg` adds `sinval_epoch()`, the `X-Sinval-Epoch` value for the calling transaction,
    so responses from other languages are fenced like TypeScript ones.
  - New Django and Go examples in `examples/polyglot`.

### Patch Changes

- Updated dependencies [549cad7]
  - @sinvaljs/core@0.3.0

## 0.2.0

### Patch Changes

- 8b308b8: Fix: on a new outbox, the first relay to become leader started from the snapshot current at that
  moment, so it skipped hints committed before it ran, including hints for clients that had
  already connected to a hub whose relay was not yet leader. `ensureSinvalSchema` now records the
  snapshot at which the outbox was created, and the first leader starts there. Existing schemas
  get it the next time `ensureSinvalSchema` runs, if no relay has run yet.
- @sinvaljs/core@0.2.0
