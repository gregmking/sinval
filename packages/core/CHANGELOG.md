# @sinvaljs/core

## 0.3.2

### Patch Changes

- 0ce9aae: Point each package's npm homepage and README links at the new documentation site,
  https://gregmking.github.io/sinval/.

## 0.3.1

No changes in this release.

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

## 0.2.0

No changes in this release.
