import { SinvalEventSource } from '@sinvaljs/client';
import { SinvalProvider, SinvalQueryBridge, createContractHelpers } from '@sinvaljs/react-query';
import { QueryClient, QueryClientProvider, useQuery } from '@tanstack/react-query';
import type { ReactNode } from 'react';
import { contract } from './contract.js';

const sinval = createContractHelpers(contract);
const projectId = '7c4a2a52-3d8e-4f43-9f0e-8b1a7f1a2b3c';
const projectScope = sinval.scope('project', { projectId });

// One SSE connection for the page, subscribed to every scope the page shows.
const source = new SinvalEventSource({
  url: '/sinval/events',
  scopes: [projectScope],
  headers: () => ({ 'x-demo-user': 'alice' }),
});

const queryClient = new QueryClient();
// The bridge turns hints into invalidateQueries calls, coalesced and jittered so a burst of
// writes costs each viewer a few refetches, not one per row.
const bridge = new SinvalQueryBridge(queryClient, { source });
source.start();

interface Task {
  readonly id: string;
  readonly title: string;
  readonly done: boolean;
}

function Tasks(): ReactNode {
  const tasks = useQuery({
    queryKey: ['tasks', projectId],
    // `meta` says which hints invalidate this query. Checked against the contract at compile time.
    meta: sinval.meta({ scopes: [['project', { projectId }]], events: ['task.changed'] }),
    // Fenced by the response's X-Sinval-Epoch: an older response never replaces newer data.
    queryFn: bridge.queryFn(async () => {
      const res = await fetch(`/projects/${projectId}/tasks`, {
        headers: { 'x-demo-user': 'alice' },
      });
      return {
        data: (await res.json()) as Task[],
        epoch: res.headers.get('x-sinval-epoch'),
      };
    }),
  });
  return (
    <ul>
      {tasks.data?.map((task) => (
        <li key={task.id}>{task.title}</li>
      ))}
    </ul>
  );
}

export function App(): ReactNode {
  return (
    <QueryClientProvider client={queryClient}>
      <SinvalProvider bridge={bridge}>
        <Tasks />
      </SinvalProvider>
    </QueryClientProvider>
  );
}
