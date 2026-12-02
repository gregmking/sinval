import { defaultTiming, type SinvalTiming } from '@sinval/client';
import { type SinvalWireHint } from '@sinval/core';
import { type QueryClient, type QueryKey } from '@tanstack/react-query';

export type CutoverPhase = 'streaming' | 'awaiting_commit' | 'refreshing' | 'handed_off' | 'error';

export interface CutoverState {
  readonly phase: CutoverPhase;
  /** Render the live stream. False only once the query holds data fetched after the commit. */
  readonly showStream: boolean;
  /** The stream has ended and the committed data is on its way. */
  readonly isHandingOff: boolean;
  readonly error: unknown;
}

export interface CutoverOptions {
  /** The query that renders the committed result (it must exist in the cache, or pass `queryFn`). */
  readonly queryKey: QueryKey;
  /** Used only if the query is not in the cache when the handoff refetch starts. */
  readonly queryFn?: () => Promise<unknown>;
  /** The run (or other entity) whose commit ends the stream. */
  readonly entityId: string;
  /** Event types that mean "the final state is committed", e.g. `['agentRun.committed']`. */
  readonly events: readonly string[];
  /** Restrict to hints from this scope key. */
  readonly scopeKey?: string;
  /** Whether the live stream has finished (completed, aborted or errored). */
  readonly streamDone: boolean;
  /**
   * If the stream is done and no commit hint has arrived after this long, refetch anyway (the
   * hint may have been lost to a reconnect that fell back to a resync). Default 5 s.
   */
  readonly commitTimeoutMs?: number;
  /** Refetch attempts before giving up with `phase: 'error'` (the stream stays visible). Default 3. */
  readonly attempts?: number;
  readonly retryDelayMs?: number;
}

const INITIAL: Record<'streaming' | 'awaiting_commit', CutoverState> = {
  streaming: { phase: 'streaming', showStream: true, isHandingOff: false, error: null },
  awaiting_commit: { phase: 'awaiting_commit', showStream: true, isHandingOff: true, error: null },
};

export function initialCutoverState(streamDone: boolean): CutoverState {
  return streamDone ? INITIAL.awaiting_commit : INITIAL.streaming;
}

interface HintSource {
  onHint(listener: (hint: SinvalWireHint) => void): () => void;
}

/**
 * Hands a live stream (tokens from any transport: AI SDK, Durable Streams, plain SSE) over to the
 * committed database state without a flicker or a stale frame (ADR-007).
 *
 * The writer commits its final rows and emits the commit event in one transaction. The controller
 * keeps `showStream` true until both (a) the stream is done and (b) a refetch of `queryKey` that
 * started after the commit hint arrived has succeeded. So whenever the stream is hidden, the query
 * already holds data that includes the commit.
 */
export class SinvalCutover {
  private state: CutoverState;
  private streamDone: boolean;
  /** Bumped whenever a newer refresh supersedes the running one. */
  private refreshGeneration = 0;
  private refresh: 'idle' | 'running' | 'done' | 'failed' = 'idle';
  private error: unknown = null;
  private commitTimer: unknown = null;
  private readonly listeners = new Set<() => void>();
  private readonly unsubscribe: () => void;
  private readonly timing: SinvalTiming;
  private disposed = false;

  constructor(
    private readonly queryClient: QueryClient,
    hints: HintSource,
    private readonly options: CutoverOptions,
    timing: SinvalTiming = defaultTiming,
  ) {
    this.timing = timing;
    this.streamDone = options.streamDone;
    this.state = initialCutoverState(options.streamDone);
    this.unsubscribe = hints.onHint((hint) => {
      if (this.isCommit(hint)) {
        this.startRefresh();
      }
    });
    this.update();
  }

  getSnapshot = (): CutoverState => this.state;

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  setStreamDone(done: boolean): void {
    if (done !== this.streamDone) {
      this.streamDone = done;
      this.update();
    }
  }

  dispose(): void {
    this.disposed = true;
    this.refreshGeneration += 1;
    this.clearCommitTimer();
    this.unsubscribe();
    this.listeners.clear();
  }

  // ---------------------------------------------------------------------------------------------

  private isCommit(hint: SinvalWireHint): boolean {
    return (
      hint.entityId === this.options.entityId &&
      this.options.events.includes(hint.eventType) &&
      (this.options.scopeKey === undefined || hint.scopeKey === this.options.scopeKey)
    );
  }

  private clearCommitTimer(): void {
    if (this.commitTimer !== null) {
      this.timing.clearTimeout(this.commitTimer);
      this.commitTimer = null;
    }
  }

  private startRefresh(): void {
    if (this.disposed) {
      return;
    }
    this.clearCommitTimer();
    const generation = ++this.refreshGeneration;
    this.refresh = 'running';
    this.error = null;
    this.update();
    void this.runRefresh(generation);
  }

  private async runRefresh(generation: number): Promise<void> {
    const attempts = this.options.attempts ?? 3;
    let lastError: unknown = null;
    for (let attempt = 1; attempt <= attempts; attempt++) {
      try {
        await this.refetchOnce();
        if (generation !== this.refreshGeneration) {
          return;
        }
        this.refresh = 'done';
        this.update();
        return;
      } catch (err) {
        lastError = err;
      }
      if (generation !== this.refreshGeneration) {
        return;
      }
      if (attempt < attempts) {
        await new Promise<void>((resolve) =>
          this.timing.setTimeout(resolve, this.options.retryDelayMs ?? 500),
        );
        if (generation !== this.refreshGeneration) {
          return;
        }
      }
    }
    this.refresh = 'failed';
    this.error = lastError;
    this.update();
  }

  /** One refetch that starts now; resolves only if it succeeded. */
  private async refetchOnce(): Promise<void> {
    const { queryKey } = this.options;
    const query = this.queryClient.getQueryCache().find({ queryKey, exact: true });
    if (query === undefined) {
      if (this.options.queryFn === undefined) {
        throw new Error('The cutover query is not in the cache and no queryFn was given.');
      }
      // `query()` replaces `fetchQuery` only in recent 5.x; the peer range starts at 5.0.
      // eslint-disable-next-line @typescript-eslint/no-deprecated
      await this.queryClient.fetchQuery({ queryKey, queryFn: this.options.queryFn, staleTime: 0 });
      return;
    }
    const startedAt = Date.now(); // Same clock TanStack uses for dataUpdatedAt.
    // cancelRefetch: a fetch that started before the commit hint must not count.
    await this.queryClient.refetchQueries(
      { queryKey, exact: true, type: 'all' },
      { cancelRefetch: true },
    );
    const state = query.state;
    if (
      state.status !== 'success' ||
      state.fetchStatus !== 'idle' ||
      state.dataUpdatedAt < startedAt
    ) {
      throw state.error ?? new Error('The cutover refetch did not complete.');
    }
  }

  private update(): void {
    if (this.disposed) {
      return;
    }
    let next: CutoverState;
    if (!this.streamDone) {
      this.clearCommitTimer();
      next = INITIAL.streaming;
    } else if (this.refresh === 'done') {
      next = { phase: 'handed_off', showStream: false, isHandingOff: false, error: null };
    } else if (this.refresh === 'running') {
      next = { phase: 'refreshing', showStream: true, isHandingOff: true, error: null };
    } else if (this.refresh === 'failed') {
      next = { phase: 'error', showStream: true, isHandingOff: false, error: this.error };
    } else {
      next = INITIAL.awaiting_commit;
      if (this.commitTimer === null) {
        this.commitTimer = this.timing.setTimeout(() => {
          this.commitTimer = null;
          this.startRefresh();
        }, this.options.commitTimeoutMs ?? 5000);
      }
    }
    if (
      next.phase !== this.state.phase ||
      next.showStream !== this.state.showStream ||
      next.error !== this.state.error
    ) {
      this.state = next;
      for (const listener of [...this.listeners]) {
        listener();
      }
    }
  }
}
