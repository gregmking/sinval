# @sinvaljs/fastify

[Fastify](https://fastify.dev) 5 adapter for the [sinval](https://github.com/gregmking/sinval) hub.

```bash
npm install @sinvaljs/fastify @sinvaljs/server fastify
```

```ts
import { setSinvalEpoch, sinvalFastify } from '@sinvaljs/fastify';

await app.register(sinvalFastify, {
  hub, // a SinvalHub from @sinvaljs/server
  getPrincipal: async (request) => {
    const user = await authenticate(request);
    return user === null ? null : { tenantId: user.tenantId, principalId: user.id };
  },
  // path: '/sinval/events' (default)
});
```

The route answers 401 without a principal, 400 for malformed scopes or `Last-Event-ID`, 403 if any
requested scope is not allowed, and otherwise opens a `text/event-stream`. Scopes come from repeated
`scope` query parameters; headers set by earlier hooks (CORS, for example) are kept.

`setSinvalEpoch(reply, epoch)` sets `X-Sinval-Epoch` from `readSinvalEpoch(tx)` (`@sinvaljs/pg`) and
adds it to `Access-Control-Expose-Headers`.

See the [quick start](https://github.com/gregmking/sinval/blob/main/docs/quickstart.md).

## License

MIT
