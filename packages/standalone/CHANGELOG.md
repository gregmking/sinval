# @sinvaljs/standalone

## 0.3.2

### Patch Changes

- 0ce9aae: Point each package's npm homepage and README links at the new documentation site,
  https://gregmking.github.io/sinval/.
- Updated dependencies [0ce9aae]
  - @sinvaljs/core@0.3.2
  - @sinvaljs/pg@0.3.2
  - @sinvaljs/server@0.3.2
  - @sinvaljs/fastify@0.3.2
  - @sinvaljs/broker-redis@0.3.2

## 0.3.1

### Patch Changes

- @sinvaljs/broker-redis@0.3.1
  - @sinvaljs/core@0.3.1
  - @sinvaljs/fastify@0.3.1
  - @sinvaljs/pg@0.3.1
  - @sinvaljs/server@0.3.1

## 0.3.0

### Minor Changes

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
- Updated dependencies [8abdf1c]
  - @sinvaljs/core@0.3.0
  - @sinvaljs/pg@0.3.0
  - @sinvaljs/broker-redis@0.3.0
  - @sinvaljs/fastify@0.3.0
  - @sinvaljs/server@0.3.0
