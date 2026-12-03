import { parseSseFrame, type SinvalSseFrame, type SinvalWireHint } from '@sinvaljs/core';
import { DecorrelatedJitterBackoff, defaultTiming, type SinvalTiming } from './timing.js';

export type SinvalSourceStatus =
  'idle' | 'connecting' | 'open' | 'backoff' | 'paused' | 'closed' | 'failed';

export type SinvalSourceErrorKind =
  | 'unauthorized'
  | 'forbidden'
  | 'bad_request'
  | 'http'
  | 'network'
  | 'protocol'
  | 'heartbeat_timeout';

export class SinvalSourceError extends Error {
  constructor(
    readonly kind: SinvalSourceErrorKind,
    message: string,
    readonly status?: number,
  ) {
    super(message);
    this.name = 'SinvalSourceError';
  }
}

export interface SinvalResyncEvent {
  readonly scopes: readonly string[];
  /** Server reasons (`retention_expired`, ...) or `cursor_rejected` when the server refused ours. */
  readonly reason: string;
}

export interface SinvalOpenEvent {
  /** True when the connection resumed from a cursor (replay covers the gap). */
  readonly resumed: boolean;
  /** The cursor the connection starts from (the server's snapshot for a fresh connection). */
  readonly cursor: string | null;
}

export interface SinvalSourceListeners {
  hint: (hint: SinvalWireHint) => void;
  resync: (event: SinvalResyncEvent) => void;
  revoked: (scopes: readonly string[]) => void;
  open: (event: SinvalOpenEvent) => void;
  status: (status: SinvalSourceStatus) => void;
  error: (error: SinvalSourceError) => void;
}

/** Page visibility, injectable; defaults to `document.visibilityState` in browsers. */
export interface VisibilitySource {
  isHidden(): boolean;
  subscribe(onChange: () => void): () => void;
}

/** Connectivity changes, injectable; defaults to the window `online` event in browsers. */
export interface OnlineSource {
  subscribe(onOnline: () => void): () => void;
}

export interface SinvalEventSourceOptions {
  /** The SSE endpoint, e.g. `https://api.example.com/sinval/events`. */
  readonly url: string;
  /** Scope keys to subscribe to (`encodeScopeKey(...)`). Sent as repeated `scope` parameters. */
  readonly scopes: readonly string[];
  /** Request headers, re-evaluated on every connect (put fresh `Authorization` here). */
  readonly headers?: () => Record<string, string> | Promise<Record<string, string>>;
  /** Resume from this cursor (a previously received `Last-Event-ID`). */
  readonly lastEventId?: string | null;
  readonly fetch?: typeof fetch;
  /**
   * Called on HTTP 401. Refresh credentials and return true to reconnect immediately. After three
   * consecutive 401s, or a false return, the source fails with `unauthorized`.
   */
  readonly onUnauthorized?: () => boolean | Promise<boolean>;
  /** Reconnect backoff bounds. Defaults: 1 s base (the server's `retry:` overrides it), 30 s cap. */
  readonly reconnect?: { readonly baseMs?: number; readonly capMs?: number };
  /**
   * Abort and reconnect when nothing arrives for this long. Must exceed the hub's heartbeat
   * interval (15 s by default). Default 45 s.
   */
  readonly heartbeatTimeoutMs?: number;
  /**
   * Disconnect after the page has been hidden this long, and reconnect (resuming from the cursor)
   * as soon as it is visible again. `null` keeps the stream open while hidden. Default 5 minutes.
   */
  readonly hiddenGraceMs?: number | null;
  readonly visibility?: VisibilitySource | null;
  readonly online?: OnlineSource | null;
  readonly timing?: SinvalTiming;
}

interface BrowserLikeGlobals {
  document?: {
    visibilityState?: string;
    addEventListener(type: string, fn: () => void): void;
    removeEventListener(type: string, fn: () => void): void;
  };
  addEventListener?: (type: string, fn: () => void) => void;
  removeEventListener?: (type: string, fn: () => void) => void;
}

function browserVisibility(): VisibilitySource | null {
  const doc = (globalThis as BrowserLikeGlobals).document;
  if (doc === undefined) {
    return null;
  }
  return {
    isHidden: () => doc.visibilityState === 'hidden',
    subscribe: (fn) => {
      doc.addEventListener('visibilitychange', fn);
      return () => {
        doc.removeEventListener('visibilitychange', fn);
      };
    },
  };
}

function browserOnline(): OnlineSource | null {
  const g = globalThis as BrowserLikeGlobals;
  if (g.addEventListener === undefined || g.removeEventListener === undefined) {
    return null;
  }
  const add = g.addEventListener.bind(g);
  const remove = g.removeEventListener.bind(g);
  return {
    subscribe: (fn) => {
      add('online', fn);
      return () => {
        remove('online', fn);
      };
    },
  };
}

const MAX_CONSECUTIVE_UNAUTHORIZED = 3;

/**
 * A Server-Sent Events client for a sinval hub, built on `fetch` so it can send any auth header
 * (the browser `EventSource` cannot). It tracks `Last-Event-ID` exactly as the per-frame cursor
 * rule requires, resumes after every disconnect, and turns server signals into events:
 * `hint`, `resync` (invalidate whole scopes), `revoked`, `open`, `status`, `error`.
 */
export class SinvalEventSource {
  private readonly listeners: {
    [K in keyof SinvalSourceListeners]: Set<SinvalSourceListeners[K]>;
  } = {
    hint: new Set(),
    resync: new Set(),
    revoked: new Set(),
    open: new Set(),
    status: new Set(),
    error: new Set(),
  };
  private readonly timing: SinvalTiming;
  private readonly fetchImpl: typeof fetch;
  private readonly backoff: DecorrelatedJitterBackoff;
  private readonly heartbeatTimeoutMs: number;
  private readonly hiddenGraceMs: number | null;
  private readonly visibility: VisibilitySource | null;
  private readonly online: OnlineSource | null;
  private scopeList: string[];
  private cursor: string | null;
  private currentStatus: SinvalSourceStatus = 'idle';
  /** Bumped on every (re)connect and on close; stale async work checks it and bails. */
  private generation = 0;
  private abortController: AbortController | null = null;
  private reconnectTimer: unknown = null;
  private hiddenTimer: unknown = null;
  private watchdog: unknown = null;
  private consecutiveUnauthorized = 0;
  private unsubscribers: (() => void)[] = [];

  constructor(private readonly options: SinvalEventSourceOptions) {
    this.timing = options.timing ?? defaultTiming;
    this.fetchImpl = options.fetch ?? globalThis.fetch.bind(globalThis);
    this.backoff = new DecorrelatedJitterBackoff(
      options.reconnect?.baseMs ?? 1000,
      options.reconnect?.capMs ?? 30_000,
      this.timing.random,
    );
    this.heartbeatTimeoutMs = options.heartbeatTimeoutMs ?? 45_000;
    this.hiddenGraceMs = options.hiddenGraceMs === undefined ? 300_000 : options.hiddenGraceMs;
    this.visibility = options.visibility === undefined ? browserVisibility() : options.visibility;
    this.online = options.online === undefined ? browserOnline() : options.online;
    this.scopeList = [...options.scopes];
    this.cursor = options.lastEventId ?? null;
  }

  get status(): SinvalSourceStatus {
    return this.currentStatus;
  }

  /** The cursor a reconnect would resume from (persist it to survive a page reload). */
  get lastEventId(): string | null {
    return this.cursor;
  }

  get scopes(): readonly string[] {
    return this.scopeList;
  }

  on<K extends keyof SinvalSourceListeners>(
    event: K,
    listener: SinvalSourceListeners[K],
  ): () => void {
    const set = this.listeners[event] as Set<SinvalSourceListeners[K]>;
    set.add(listener);
    return () => {
      set.delete(listener);
    };
  }

  start(): void {
    if (this.currentStatus !== 'idle') {
      return;
    }
    if (this.visibility !== null && this.hiddenGraceMs !== null) {
      const visibility = this.visibility;
      this.unsubscribers.push(
        visibility.subscribe(() => {
          this.onVisibilityChange(visibility.isHidden());
        }),
      );
    }
    if (this.online !== null) {
      this.unsubscribers.push(
        this.online.subscribe(() => {
          if (this.currentStatus === 'backoff') {
            this.reconnectNow();
          }
        }),
      );
    }
    this.connect();
  }

  /** Change the subscribed scopes; reconnects and keeps the cursor (new scopes replay harmlessly). */
  setScopes(scopes: readonly string[]): void {
    this.scopeList = [...scopes];
    if (this.isActive()) {
      this.reconnectNow();
    }
  }

  close(): void {
    this.teardownConnection();
    this.clearTimer('reconnectTimer');
    this.clearTimer('hiddenTimer');
    for (const unsubscribe of this.unsubscribers.splice(0)) {
      unsubscribe();
    }
    this.setStatus('closed');
  }

  // ---------------------------------------------------------------------------------------------

  private isActive(): boolean {
    return (
      this.currentStatus === 'connecting' ||
      this.currentStatus === 'open' ||
      this.currentStatus === 'backoff'
    );
  }

  private emit<K extends keyof SinvalSourceListeners>(
    event: K,
    ...args: Parameters<SinvalSourceListeners[K]>
  ): void {
    for (const listener of [...this.listeners[event]]) {
      (listener as (...a: Parameters<SinvalSourceListeners[K]>) => void)(...args);
    }
  }

  private setStatus(status: SinvalSourceStatus): void {
    if (this.currentStatus !== status) {
      this.currentStatus = status;
      this.emit('status', status);
    }
  }

  private clearTimer(name: 'reconnectTimer' | 'hiddenTimer' | 'watchdog'): void {
    if (this[name] !== null) {
      this.timing.clearTimeout(this[name]);
      this[name] = null;
    }
  }

  private teardownConnection(): void {
    this.generation += 1;
    this.clearTimer('watchdog');
    this.abortController?.abort();
    this.abortController = null;
  }

  private reconnectNow(): void {
    this.clearTimer('reconnectTimer');
    this.backoff.reset();
    this.connect();
  }

  private fail(error: SinvalSourceError): void {
    this.teardownConnection();
    this.setStatus('failed');
    this.emit('error', error);
  }

  private scheduleReconnect(error: SinvalSourceError | null): void {
    this.teardownConnection();
    if (error !== null) {
      this.emit('error', error);
    }
    this.setStatus('backoff');
    this.clearTimer('reconnectTimer');
    this.reconnectTimer = this.timing.setTimeout(() => {
      this.reconnectTimer = null;
      this.connect();
    }, this.backoff.next());
  }

  private onVisibilityChange(hidden: boolean): void {
    if (hidden) {
      if (this.hiddenTimer === null && this.isActive()) {
        this.hiddenTimer = this.timing.setTimeout(() => {
          this.hiddenTimer = null;
          this.teardownConnection();
          this.clearTimer('reconnectTimer');
          this.setStatus('paused');
        }, this.hiddenGraceMs ?? 0);
      }
      return;
    }
    this.clearTimer('hiddenTimer');
    if (this.currentStatus === 'paused' || this.currentStatus === 'backoff') {
      this.reconnectNow(); // Catch up immediately: the cursor replays what was missed.
    }
  }

  private buildUrl(): string {
    const url = new URL(this.options.url);
    url.searchParams.delete('scope');
    for (const scope of this.scopeList) {
      url.searchParams.append('scope', scope);
    }
    return url.toString();
  }

  private armWatchdog(generation: number): void {
    this.clearTimer('watchdog');
    this.watchdog = this.timing.setTimeout(() => {
      if (generation === this.generation) {
        this.scheduleReconnect(
          new SinvalSourceError('heartbeat_timeout', 'No data from the server; reconnecting.'),
        );
      }
    }, this.heartbeatTimeoutMs);
  }

  private connect(): void {
    this.teardownConnection();
    const generation = this.generation;
    const controller = new AbortController();
    this.abortController = controller;
    this.setStatus('connecting');
    void this.run(generation, controller);
  }

  private async run(generation: number, controller: AbortController): Promise<void> {
    const resumedFrom = this.cursor;
    let response: Response;
    try {
      const headers: Record<string, string> = {
        accept: 'text/event-stream',
        ...(await this.options.headers?.()),
      };
      if (resumedFrom !== null) {
        headers['last-event-id'] = resumedFrom;
      }
      if (generation !== this.generation) {
        return;
      }
      response = await this.fetchImpl(this.buildUrl(), { headers, signal: controller.signal });
    } catch (err) {
      if (generation === this.generation) {
        this.scheduleReconnect(new SinvalSourceError('network', errorMessage(err)));
      }
      return;
    }
    if (generation !== this.generation) {
      void response.body?.cancel().catch(() => undefined);
      return;
    }

    if (response.status !== 200 || response.body === null) {
      void response.body?.cancel().catch(() => undefined);
      await this.handleRejected(response.status, resumedFrom);
      return;
    }

    this.consecutiveUnauthorized = 0;
    this.setStatus('open');
    if (resumedFrom !== null) {
      this.emit('open', { resumed: true, cursor: resumedFrom });
    }
    await this.read(response.body, generation, resumedFrom === null);
  }

  private async handleRejected(status: number, resumedFrom: string | null): Promise<void> {
    if (status === 401) {
      this.consecutiveUnauthorized += 1;
      const retry =
        this.options.onUnauthorized !== undefined &&
        this.consecutiveUnauthorized <= MAX_CONSECUTIVE_UNAUTHORIZED &&
        (await this.options.onUnauthorized());
      if (retry && this.currentStatus === 'connecting') {
        this.reconnectNow();
      } else if (this.currentStatus === 'connecting') {
        this.fail(
          new SinvalSourceError('unauthorized', 'The server rejected the credentials.', 401),
        );
      }
      return;
    }
    if (status === 403) {
      this.fail(new SinvalSourceError('forbidden', 'Not authorized for these scopes.', 403));
      return;
    }
    if (status === 400 && resumedFrom !== null) {
      // The server refused our cursor: anything since it may be missing. Start fresh and tell the
      // app to treat every scope as stale.
      this.cursor = null;
      this.emit('resync', { scopes: [...this.scopeList], reason: 'cursor_rejected' });
      this.reconnectNow();
      return;
    }
    if (status === 429 || status >= 500 || status === 200) {
      this.scheduleReconnect(
        new SinvalSourceError('http', `Server responded ${status}; retrying.`, status),
      );
      return;
    }
    this.fail(
      new SinvalSourceError(
        status === 400 ? 'bad_request' : 'http',
        `Server responded ${status}.`,
        status,
      ),
    );
  }

  private async read(
    body: ReadableStream<Uint8Array>,
    generation: number,
    fresh: boolean,
  ): Promise<void> {
    const reader = body.getReader();
    const decoder = new TextDecoder();
    let buffer = '';
    let openEmitted = !fresh;
    let sawFrame = false;
    this.armWatchdog(generation);
    try {
      for (;;) {
        const { done, value } = await reader.read();
        if (generation !== this.generation) {
          return;
        }
        if (done) {
          break;
        }
        this.armWatchdog(generation);
        buffer += decoder.decode(value, { stream: true }).replace(/\r\n?/g, '\n');
        let idx: number;
        while ((idx = buffer.indexOf('\n\n')) !== -1) {
          const block = buffer.slice(0, idx);
          buffer = buffer.slice(idx + 2);
          const retry = /^retry:\s*(\d+)\s*$/m.exec(block)?.[1];
          if (retry !== undefined) {
            this.backoff.setBase(Number(retry));
          }
          let frame: SinvalSseFrame | null;
          try {
            frame = parseSseFrame(block);
          } catch (err) {
            this.scheduleReconnect(new SinvalSourceError('protocol', errorMessage(err)));
            return;
          }
          if (frame === null) {
            continue;
          }
          if (!sawFrame) {
            sawFrame = true;
            this.backoff.reset();
          }
          this.handleFrame(frame);
          if (generation !== this.generation) {
            return; // A listener closed or reconfigured the source.
          }
          if (frame.id !== undefined) {
            this.cursor = frame.id;
            if (!openEmitted) {
              openEmitted = true;
              this.emit('open', { resumed: false, cursor: frame.id });
            }
          }
        }
      }
    } catch (err) {
      if (generation === this.generation) {
        this.scheduleReconnect(new SinvalSourceError('network', errorMessage(err)));
      }
      return;
    } finally {
      reader.releaseLock();
    }
    if (generation !== this.generation) {
      return;
    }
    if (this.scopeList.length === 0) {
      this.teardownConnection();
      this.setStatus('closed'); // Every scope was revoked; the server ended the stream.
      return;
    }
    this.scheduleReconnect(null);
  }

  private handleFrame(frame: SinvalSseFrame): void {
    switch (frame.kind) {
      case 'hint':
        this.emit('hint', frame.hint);
        return;
      case 'resync_required':
        this.emit('resync', { scopes: frame.scopes ?? [...this.scopeList], reason: frame.reason });
        return;
      case 'revoked': {
        const revoked = new Set(frame.scopes);
        this.scopeList = this.scopeList.filter((s) => !revoked.has(s));
        this.emit('revoked', frame.scopes);
        return;
      }
      case 'heartbeat':
        return;
    }
  }
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}
