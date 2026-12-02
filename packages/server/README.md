# @sinvaljs/server

The SSE hub of [sinval](https://github.com/gregmking/sinval), independent of any web framework,
plus a handler for the Web `Request` / `Response` API.

```bash
npm install @sinvaljs/server @sinvaljs/pg
```

Requires Node.js 22 or later (or Bun, Deno, or another runtime with Web streams).

```ts
import { SinvalHub, createSinvalHandler } from '@sinvaljs/server';

const hub = new SinvalHub({
  executor: pool, // reads the outbox to replay what a reconnecting client missed
  authorizeScopes: async (principal, requested) => {
    const allowed = await scopesFor(principal); // from your database
    return requested.filter((key) => allowed.has(key));
  },
});
const relay = new SinvalPgRelay({ connect, onTick: (tick) => hub.onTick(tick) });

// Hono, Next.js route handlers, Bun, Deno, ...
const handler = createSinvalHandler({
  hub,
  getPrincipal: async (request) => verifySession(request), // { tenantId, principalId } or null
});
```

For Fastify, use [`@sinvaljs/fastify`](https://www.npmjs.com/package/@sinvaljs/fastify).

What the hub does
([ADR-004](https://github.com/gregmking/sinval/blob/main/docs/adr/004-sse-hub-isolation-revocation-and-backpressure.md)):

- One stream per browser for many scopes, filtered by tenant and scope both live and on replay.
- Authorization is all or nothing when a connection opens (401, 400, 403, then the stream).
- `emitRevocation` removes a scope from open connections within one relay tick.
- Reconnects with `Last-Event-ID` replay exactly what was missed; past retention, the client gets
  one `resync_required` event and refetches.
- A slow or stalled client is disconnected rather than buffered without limit; it resumes without
  loss when it reconnects.

`applySinvalEpochHeader(headers, epoch)` adds `X-Sinval-Epoch` to a Web `Headers` and exposes it to
cross-origin `fetch`.

See the [quick start](https://github.com/gregmking/sinval/blob/main/docs/quickstart.md).

## License

MIT
