---
title: Streams to committed rows
description: Hand a view over from a live stream (an AI response) to the committed rows without a flicker.
---

AI features stream tokens to the user while an agent runs, then save a final result to
PostgreSQL. The UI has to switch from the stream to the saved rows, and that switch is where
products flicker:

- the stream ends and the UI shows the database view before it has refetched, so the user sees
  the pre-run state for a moment;
- or the UI refetches the moment the stream ends, but the agent hasn't committed yet, so the
  refetch returns the old row;
- or a refetch that started before the commit lands after it and is taken as fresh.

sinval doesn't carry the tokens: keep streaming them with whatever you use now (the Vercel AI SDK,
plain SSE, WebSockets). It provides the **handoff**, through the invalidation channel it already
has. This is available with TanStack Query (React, Vue, and the framework-neutral bridge).

## 1. Emit a commit event with the result

Write the final rows and emit a commit event in the same transaction, with the run id as the
entity id:

```ts
// contract: 'agentRun.committed': { scope: 'project', hasEntityId: true }
await withTenantTransaction(pool, tenantId, async (tx) => {
  await tx.query('UPDATE agent_runs SET status = $2, output = $3 WHERE id = $1', [
    runId,
    'done',
    output,
  ]);
  await emitHint(tx, contract, 'agentRun.committed', {
    tenantId,
    scope: { projectId },
    entityId: runId,
  });
});
```

When the hint is delivered, the rows are committed and visible.

## 2. Hand off in the browser

```tsx
import { useSinvalCutover } from '@sinvaljs/react-query';

function RunView({ runId, projectId }: { runId: string; projectId: string }) {
  const stream = useMyTokenStream(runId); // your streaming transport
  const run = useQuery({
    queryKey: ['run', runId],
    meta: sinval.meta({ scopes: [['project', { projectId }]], entityId: runId }),
    queryFn: () => fetchRun(runId),
  });

  const cutover = useSinvalCutover({
    queryKey: ['run', runId],
    entityId: runId,
    events: ['agentRun.committed'],
    streamDone: stream.done, // completed, aborted or errored
  });

  return cutover.showStream ? (
    <Markdown text={stream.text} />
  ) : (
    <Markdown text={run.data!.output} />
  );
}
```

`showStream` stays `true` until both:

- the stream is done, and
- a refetch of the query that **started after the commit hint arrived** has succeeded.

A fetch that was already in flight when the hint arrived (and may have read the pre-commit row)
is cancelled rather than counted. If the hint arrives before the stream ends, the refetch starts
at once and the handoff happens the moment the stream ends.

The phases are `streaming` → `awaiting_commit` → `refreshing` → `handed_off`, or `error`.
`cutover.phase` and `cutover.isHandingOff` let you show a subtle "saving" state.

## Lost hints and failures

- If the stream is done and no commit hint arrives within `commitTimeoutMs` (default 5 s), the
  cutover refetches anyway. A hint can be lost when a reconnect falls back to a resync, and a run
  that crashed may never commit. Set it above your slowest commit.
- A failed refetch is retried (`attempts`, default 3). After the last attempt the phase is `error`
  and the stream stays visible: the cutover never hides the stream without committed data to show
  instead.
- The query that renders the result should be mounted (hidden is fine), or pass `queryFn` to the
  cutover so the refetch has something to run.

## Other frameworks

- Vue: `useSinvalCutover(() => options)` from `@sinvaljs/vue-query` returns a ref.
- Anywhere else: `new SinvalCutover(queryClient, bridge, options)` from `@sinvaljs/tanstack-query`,
  with `setStreamDone`, `subscribe`, `getSnapshot` and `dispose`.

The design, and the tests that check no frame ever shows a blank or the pre-commit row, are in
[ADR-007](https://github.com/gregmking/sinval/blob/main/docs/adr/007-stream-to-db-cutover.md).
