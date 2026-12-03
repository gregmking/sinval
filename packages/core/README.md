# @sinvaljs/core

The shared pieces of [sinval](https://github.com/gregmking/sinval): the typed contract, scope keys,
the SSE wire format, resume cursors and epochs. No runtime dependencies; runs in Node.js and
browsers.

```bash
npm install @sinvaljs/core
```

Most applications use one export directly, `defineSinvalContract`, in a module that both the
server and the browser import:

```ts
import { defineSinvalContract } from '@sinvaljs/core';
import { z } from 'zod';

export const contract = defineSinvalContract({
  scopes: {
    project: z.object({ projectId: z.string().uuid() }),
  },
  events: {
    'task.changed': { scope: 'project', hasEntityId: true },
  },
});

contract.encodeScope('project', { projectId }); // 'project:projectId=…'
```

Scope parameters are validated with any synchronous [Standard Schema](https://standardschema.dev)
library (Zod, Valibot, ArkType, ...). Hints carry a scope, an event type and at most an opaque
entity ID: never row data ([ADR-001](https://github.com/gregmking/sinval/blob/main/docs/adr/001-contentless-invalidation-first.md)).

The rest (`encodeCursor` / `decodeCursor`, `formatSseFrame` / `parseSseFrame`, `encodeEpoch` /
`compareSnapshots`, ...) is used by the other `@sinvaljs/*` packages and by custom transports.

Start with the [quick start](https://github.com/gregmking/sinval/blob/main/docs/quickstart.md).

## License

MIT
