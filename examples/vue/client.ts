// The quick start's browser side in Vue. The server is unchanged (../quickstart/server.ts).
import { SinvalEventSource } from '@sinvaljs/client';
import {
  SinvalPlugin,
  createContractHelpers,
  createSinvalBridge,
  useSinvalStatus,
} from '@sinvaljs/vue-query';
import { QueryClient, VueQueryPlugin, useQuery } from '@tanstack/vue-query';
import { createApp, defineComponent, h } from 'vue';
import { contract } from '../quickstart/contract.js';

const sinval = createContractHelpers(contract);
const projectId = '7c4a2a52-3d8e-4f43-9f0e-8b1a7f1a2b3c';

// One SSE connection for the page, subscribed to every scope the page shows.
const source = new SinvalEventSource({
  url: '/sinval/events',
  scopes: [sinval.scope('project', { projectId })],
  headers: () => ({ 'x-demo-user': 'alice' }),
});

const queryClient = new QueryClient();
// createSinvalBridge is `new SinvalQueryBridge` typed for Vue Query's client.
const bridge = createSinvalBridge(queryClient, { source });
source.start();

interface Task {
  readonly id: string;
  readonly title: string;
  readonly done: boolean;
}

const Tasks = defineComponent({
  setup() {
    const status = useSinvalStatus(source);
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
    return () =>
      h('section', [
        h('p', status.value === 'open' ? 'Live' : 'Reconnecting…'),
        h(
          'ul',
          (tasks.data.value ?? []).map((task) => h('li', { key: task.id }, task.title)),
        ),
      ]);
  },
});

createApp(Tasks).use(VueQueryPlugin, { queryClient }).use(SinvalPlugin, { bridge }).mount('#app');
