// Shared by the server and the browser. Scopes are what clients subscribe to; events are the
// contentless hints the server emits inside its transactions.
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
