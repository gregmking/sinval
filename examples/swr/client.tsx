// The quick start's browser side with SWR. The server is unchanged (../quickstart/server.ts).
import { SinvalEventSource } from '@sinvaljs/client';
import {
  SinvalSWRBridge,
  SinvalSWRProvider,
  createSinvalSWRHelpers,
  useSinvalSWR,
} from '@sinvaljs/swr';
import type { ReactNode } from 'react';
import { contract } from '../quickstart/contract.js';

const sinval = createSinvalSWRHelpers(contract);
const projectId = '7c4a2a52-3d8e-4f43-9f0e-8b1a7f1a2b3c';

interface Task {
  readonly id: string;
  readonly title: string;
  readonly done: boolean;
}

// One SSE connection for the page. Hints are coalesced and jittered, then the keys they affect
// are revalidated, so a burst of writes costs each viewer a few refetches.
const source = new SinvalEventSource({
  url: '/sinval/events',
  scopes: [contract.encodeScope('project', { projectId })],
  headers: () => ({ 'x-demo-user': 'alice' }),
});
const bridge = new SinvalSWRBridge({ source });
source.start();

// Fenced by the response's X-Sinval-Epoch: an older response never replaces newer data.
const fetchTasks = bridge.fetcher(async ([, id]: readonly [string, string]) => {
  const res = await fetch(`/projects/${id}/tasks`, { headers: { 'x-demo-user': 'alice' } });
  return { data: (await res.json()) as Task[], epoch: res.headers.get('x-sinval-epoch') };
});

function Tasks(): ReactNode {
  const { data } = useSinvalSWR(['tasks', projectId], fetchTasks, {
    // Which hints revalidate this key. Checked against the contract at compile time.
    sinval: sinval.deps({ scopes: [['project', { projectId }]], events: ['task.changed'] }),
  });
  return (
    <ul>
      {data?.map((task) => (
        <li key={task.id}>{task.title}</li>
      ))}
    </ul>
  );
}

export function App(): ReactNode {
  // Inside your SWRConfig, if you have one: the provider attaches to its cache.
  return (
    <SinvalSWRProvider bridge={bridge}>
      <Tasks />
    </SinvalSWRProvider>
  );
}
