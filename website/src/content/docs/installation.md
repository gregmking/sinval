---
title: Installation
description: The sinval packages, what each does, and which ones you need.
---

## Requirements

- **PostgreSQL 14 or later.** CI tests against 14, 15, 16 and 17.
- **Node.js 22 or later** for the server packages. The web handler also runs on Bun and Deno.
- **Redis 7+ or Valkey 8+**, only if you run more than one server instance.

All packages are ESM only and published with npm provenance.

## Pick your packages

**Node.js server:**

```bash
npm install @sinvaljs/core @sinvaljs/pg @sinvaljs/server pg
# and the route for your framework
npm install @sinvaljs/fastify fastify          # Fastify 5
# Hono, Next.js, Bun, Deno: createSinvalHandler from @sinvaljs/server
```

**Any other backend** (Python, Go, Ruby, Java, .NET, ...): emit hints with
[SQL functions](/sinval/guides/emitting-from-sql/), and run the
[standalone service](/sinval/guides/standalone-service/) beside your app:

```bash
docker run ghcr.io/gregmking/sinval-standalone:0.3   # or: npx @sinvaljs/standalone
```

**Browser:**

```bash
# React + TanStack Query
npm install @sinvaljs/core @sinvaljs/client @sinvaljs/react-query @tanstack/react-query
# Vue + TanStack Query
npm install @sinvaljs/core @sinvaljs/client @sinvaljs/vue-query @tanstack/vue-query
# Svelte, Solid or Angular Query
npm install @sinvaljs/core @sinvaljs/client @sinvaljs/tanstack-query
# Redux Toolkit Query
npm install @sinvaljs/core @sinvaljs/client @sinvaljs/rtk-query @reduxjs/toolkit
# SWR
npm install @sinvaljs/core @sinvaljs/client @sinvaljs/swr swr
```

Contracts validate scope parameters with any synchronous
[Standard Schema](https://standardschema.dev) library, such as Zod, Valibot or ArkType. Install the
one you use.

## The packages

All `@sinvaljs/*` packages share one version number.

| Package                    | What it does                                                                                  |
| :------------------------- | :-------------------------------------------------------------------------------------------- |
| `@sinvaljs/core`           | Contract, scope keys, SSE wire format, cursors and epochs. No dependencies.                   |
| `@sinvaljs/pg`             | Emit hints in your transactions (TypeScript or SQL); the relay; partitions and retention.     |
| `@sinvaljs/server`         | The SSE hub, and a Web `Request`/`Response` handler.                                          |
| `@sinvaljs/fastify`        | Fastify 5 route for the hub.                                                                  |
| `@sinvaljs/client`         | fetch-based SSE client with resume, backoff and auth refresh; cache-neutral invalidation.     |
| `@sinvaljs/tanstack-query` | TanStack Query invalidation, epoch fencing and stream-to-database cutover, for any framework. |
| `@sinvaljs/react-query`    | The above, plus a React provider and hooks.                                                   |
| `@sinvaljs/vue-query`      | The above, plus a Vue plugin and composables.                                                 |
| `@sinvaljs/rtk-query`      | Redux Toolkit Query: scopes as tags, invalidated in coalesced batches.                        |
| `@sinvaljs/swr`            | SWR: keys revalidated in coalesced batches, with optional epoch fencing.                      |
| `@sinvaljs/broker-redis`   | Fan-out to several server instances through a Redis or Valkey stream.                         |
| `@sinvaljs/standalone`     | The relay, hub and SSE route as a service (npm CLI or container image), for any backend.      |

Every export is listed in the [API reference](/sinval/reference/api/).
