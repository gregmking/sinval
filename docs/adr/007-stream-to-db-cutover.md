# ADR-007: Protocol-Agnostic Stream-to-DB Cutover Instead of Token-Chunk Storage

- **Status:** Accepted
- **Date:** 2026-12-02

## Context

AI features stream tokens to the user while an agent runs, then persist a final result
(messages, artifacts, a status) to PostgreSQL. The UI has to switch from the live stream to the
committed rows, and that switch is where products flicker:

- the stream ends, the UI shows the database view, the query has not refetched yet, and the user
  sees the **pre-run state** (an empty message, "running") for a moment;
- or the UI refetches the moment the stream ends, but the agent has not committed yet, so the
  refetch returns the old row and the UI shows it until something else invalidates the query;
- or a refetch that **started before the commit** resolves after it and is taken as fresh.

The first plan stored token chunks in a partitioned PostgreSQL log and replayed them over sinval.
That duplicates what dedicated stream transports already do well (Vercel AI SDK, Durable Streams,
TanStack AI, plain SSE), and puts high-volume ephemeral tokens into the transactional database.

## Decision

sinval does not carry tokens. It provides the **handoff** from whatever transport streams them to
the committed state, through the invalidation channel it already has.

1. **Writer.** The agent writes its final rows and emits a commit event (for example
   `agentRun.committed`, with the run id as `entityId`) **in the same transaction**. When the hint
   is delivered, the rows are committed and visible.
2. **Client.** `SinvalCutover` (or the `useSinvalCutover` hook) takes the query that renders the
   committed result, the entity id, the commit event types, and whether the stream is done. It
   keeps `showStream` true until both:
   - the stream is done (completed, aborted or errored), and
   - a refetch of the query that **started after the commit hint arrived** has succeeded.

   The refetch runs with `cancelRefetch`, so a fetch that was already in flight when the hint
   arrived (and may have read the pre-commit row) is cancelled rather than counted. If the hint
   arrives before the stream ends, the refetch starts at once and the handoff happens the moment
   the stream ends, with no wait.

3. **Lost hints.** If the stream is done and no commit hint arrives within `commitTimeoutMs`
   (default 5 s), the controller refetches anyway. A hint can be lost when a reconnect falls back
   to a resync, and a run that crashed may never commit.
4. **Failures.** A failed refetch is retried (`attempts`, default 3). After the last attempt the
   phase is `error` and the stream stays visible. The controller never hides the stream without
   committed data to show instead.

Phases: `streaming` → `awaiting_commit` → `refreshing` → `handed_off`, or `error`.

## Consequences

- **The invariant the tests enforce:** whenever `showStream` is false, the query cache holds data
  fetched after the commit. Unit tests cover hint-before-end, hint-after-end, a pre-commit fetch
  racing the hint, a lost hint, retries, and unrelated hints. The integration gate runs a real
  commit through PostgreSQL, the relay, the hub and the SSE client. A jsdom test renders the hook
  and checks that no frame shows a blank or the pre-commit row.
- Mutation checks: letting a pre-commit fetch count (no `cancelRefetch`), or handing off before the
  stream ends, each fail exactly the test written for that case.
- The query that renders the committed result should be mounted (rendered hidden is fine), or the
  cutover needs a `queryFn`, so the refetch has something to run.
- The fallback refetch after `commitTimeoutMs` can show the pre-commit row if a commit takes
  longer than the timeout and its hint is also lost; the later hint (or the next invalidation)
  then corrects it. Set `commitTimeoutMs` above your slowest commit.
- sinval stays transport-agnostic for tokens, and the transactional database never stores them.
