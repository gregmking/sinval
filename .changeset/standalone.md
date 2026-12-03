---
'@sinvaljs/standalone': minor
'@sinvaljs/pg': minor
---

Run sinval beside a backend in any language (ADR-009).

- New `@sinvaljs/standalone`: the relay, the hub and the SSE route as a service, from npm
  (`npx @sinvaljs/standalone`) or as the image `ghcr.io/gregmking/sinval-standalone`. It
  identifies users by JWT or by asking your app (forward auth), authorizes scopes with an SQL
  function or a webhook, and serves `/health` and Prometheus `/metrics`. Several instances share
  work through Redis or Valkey.
- `@sinvaljs/pg` adds `sinval_epoch()`, the `X-Sinval-Epoch` value for the calling transaction,
  so responses from other languages are fenced like TypeScript ones.
- New Django and Go examples in `examples/polyglot`.
