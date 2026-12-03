// The quick start's browser side with Redux Toolkit Query. The server is unchanged
// (../quickstart/server.ts).
import { SinvalEventSource } from '@sinvaljs/client';
import { SINVAL_TAG_TYPE, connectSinval, createSinvalTags } from '@sinvaljs/rtk-query';
import { configureStore } from '@reduxjs/toolkit';
import { createApi, fetchBaseQuery } from '@reduxjs/toolkit/query/react';
import type { ReactNode } from 'react';
import { Provider } from 'react-redux';
import { contract } from '../quickstart/contract.js';

const sinval = createSinvalTags(contract);
const projectId = '7c4a2a52-3d8e-4f43-9f0e-8b1a7f1a2b3c';

interface Task {
  readonly id: string;
  readonly title: string;
  readonly done: boolean;
}

const api = createApi({
  baseQuery: fetchBaseQuery({ baseUrl: '/', headers: { 'x-demo-user': 'alice' } }),
  // 'Sinval' must be a tag type for sinval's tags to type-check.
  tagTypes: [SINVAL_TAG_TYPE],
  endpoints: (build) => ({
    tasks: build.query<Task[], string>({
      query: (id) => `projects/${id}/tasks`,
      // Which hints refetch this query: any in the project's scope.
      providesTags: (_result, _error, id) => [sinval.tag('project', { projectId: id })],
    }),
  }),
});

const store = configureStore({
  reducer: { [api.reducerPath]: api.reducer },
  middleware: (getDefault) => getDefault().concat(api.middleware),
});

// One SSE connection for the page. Hints are coalesced and jittered, then dispatched as one
// invalidateTags per flush, so a burst of writes costs each viewer a few refetches.
const source = new SinvalEventSource({
  url: '/sinval/events',
  scopes: [contract.encodeScope('project', { projectId })],
  headers: () => ({ 'x-demo-user': 'alice' }),
});
connectSinval({ api, dispatch: store.dispatch, source });
source.start();

function Tasks(): ReactNode {
  // currentData, not data: after a revocation the refetch fails and data would keep the old rows.
  const { currentData } = api.useTasksQuery(projectId);
  return (
    <ul>
      {currentData?.map((task) => (
        <li key={task.id}>{task.title}</li>
      ))}
    </ul>
  );
}

export function App(): ReactNode {
  return (
    <Provider store={store}>
      <Tasks />
    </Provider>
  );
}
