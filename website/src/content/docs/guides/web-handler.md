---
title: Web handler (Hono, Next.js, Bun, Deno)
description: Serve the SSE route from any runtime with the Web Request/Response API.
sidebar:
  label: Web handler
---

`createSinvalHandler` from `@sinvaljs/server` turns a hub into a
`(request: Request) => Promise<Response>`. It works anywhere the Web `Request`, `Response` and
streams APIs do: Hono, Next.js route handlers, Bun, Deno, and Node.js itself.

```bash
npm install @sinvaljs/core @sinvaljs/pg @sinvaljs/server pg
```

The hub and relay are set up exactly as in the [Fastify guide](/sinval/guides/fastify/#hub-and-relay).
The relay needs a long-lived process with a session-mode PostgreSQL connection, so serverless
functions that freeze between requests are not a good fit for it; run the relay and hub in a
long-lived server, or use the [standalone service](/sinval/guides/standalone-service/).

```ts
import { createSinvalHandler } from '@sinvaljs/server';

const sinvalEvents = createSinvalHandler({
  hub,
  getPrincipal: async (request) => {
    const session = await verifySession(request); // your existing auth
    return session === null ? null : { tenantId: session.tenantId, principalId: session.userId };
  },
  // getScopeKeys: (request) => ..., default: every `scope` query parameter
  // retryMs: 2000, the SSE `retry:` hint
  // headers: { 'access-control-allow-origin': 'https://app.example.com' },
});
```

It answers 405 for anything but `GET`, then 401, 400 and 403 as described in
[Fastify](/sinval/guides/fastify/#the-route), and otherwise a 200 `text/event-stream` with
`cache-control: no-cache, no-transform` and `x-accel-buffering: no` (so nginx doesn't buffer it).

## Hono

```ts
import { Hono } from 'hono';

const app = new Hono();
app.get('/sinval/events', (c) => sinvalEvents(c.req.raw));
```

## Next.js route handler

```ts
// app/sinval/events/route.ts
export const dynamic = 'force-dynamic';
export const runtime = 'nodejs';

export function GET(request: Request) {
  return sinvalEvents(request);
}
```

Create the hub and relay once per server process (in a module, not per request). On platforms
that run route handlers as short-lived functions, serve the stream from a long-lived server or the
standalone service instead.

## Bun and Deno

```ts
Bun.serve({
  port: 3000,
  fetch: (request) =>
    new URL(request.url).pathname === '/sinval/events' ? sinvalEvents(request) : app.fetch(request),
});
```

```ts
Deno.serve((request) =>
  new URL(request.url).pathname === '/sinval/events' ? sinvalEvents(request) : app(request),
);
```

## Epochs on Web responses

```ts
import { applySinvalEpochHeader } from '@sinvaljs/server';

const headers = applySinvalEpochHeader(new Headers({ 'content-type': 'application/json' }), epoch);
return new Response(JSON.stringify(rows), { headers });
```

It sets `X-Sinval-Epoch` and adds it to `Access-Control-Expose-Headers`; with a `null` epoch it
leaves the headers unchanged. See [Epochs](/sinval/concepts/epochs/).
