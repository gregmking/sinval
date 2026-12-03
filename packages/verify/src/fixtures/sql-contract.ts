// A contract module for the `sinval contract sync` CLI test.
import { defineSinvalContract } from '@sinvaljs/core';
import { z } from 'zod';

export const contract = defineSinvalContract({
  scopes: {
    project: z.object({ projectId: z.string() }),
  },
  events: {
    'task.changed': { scope: 'project', hasEntityId: true },
  },
});
