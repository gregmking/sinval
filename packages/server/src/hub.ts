import {
  SINVAL_ALL_SCOPES,
  SINVAL_REVOKE_EVENT,
  decodeCursor,
  encodeCursor,
  formatSseFrame,
  hintFramesForPage,
  isControlEventType,
  isSnapshotLeq,
  isVisibleInSnapshot,
  type PgSnapshot,
  type SinvalCursor,
  type SinvalOutboxRow,
  type SinvalSseFrame,
  type SinvalWireHint,
} from '@sinvaljs/core';
import {
  getCurrentSnapshot,
  streamReplayFromCursor,
  type QueryExecutor,
  type SinvalTick,
} from '@sinvaljs/pg';
import { SinvalAuthorizationError, SinvalRequestError } from './errors.js';

/** Who is connecting. Both values come from the application's own authentication. */
export interface SinvalPrincipal {
  readonly tenantId: string;
  readonly principalId: string;
}

/**
 * Decide which requested scope keys the principal may subscribe to; return the allowed subset.
 * Read permissions from committed database state: the hub calls this only after the connection
 * is registered for revocations (see ADR-004, "Authorize after registering").
 */
export type SinvalAuthorizeScopes = (
  principal: SinvalPrincipal,
  requestedScopeKeys: readonly string[],
) => Promise<readonly string[]> | readonly string[];

/**
 * Where a connection's SSE bytes go. Framework adapters implement it over their response stream.
 */
export interface SinvalSink {
  write(chunk: string): void;
  /** Bytes written but not yet flushed to the client (Node: `res.writableLength`). */
  readonly bufferedBytes: number;
  close(): void;
}

export type SinvalCloseReason =
  | 'client'
  | 'revoked'
  | 'evicted_slow_consumer'
  | 'evicted_replay_backlog'
  | 'replay_failed'
  | 'hub_closed';

export type SinvalHubEvent =
  | {
      readonly type: 'connected';
      readonly connectionId: number;
      readonly tenantId: string;
      readonly principalId: string;
      readonly scopes: readonly string[];
      readonly resumed: boolean;
    }
  | {
      readonly type: 'replayed';
      readonly connectionId: number;
      readonly hints: number;
      readonly outcome: 'complete' | 'resync_required';
      readonly durationMs: number;
    }
  | { readonly type: 'revoked'; readonly connectionId: number; readonly scopes: readonly string[] }
  | { readonly type: 'resync_sent'; readonly connectionId: number; readonly reason: string }
  | { readonly type: 'closed'; readonly connectionId: number; readonly reason: SinvalCloseReason }
  | { readonly type: 'error'; readonly connectionId: number; readonly error: unknown };

export interface SinvalHubOptions {
  /** Pooled executor for replays (any role that can read the outbox). */
  readonly executor: QueryExecutor;
  readonly schema?: string;
  readonly authorizeScopes: SinvalAuthorizeScopes;
  /** Keep-alive interval; also carries the latest cursor to idle connections. Default 15s. */
  readonly heartbeatMs?: number;
  /** Close a connection whose unflushed output exceeds this many bytes. Default 1 MiB. */
  readonly highWaterBytes?: number;
  /** Close a connection that buffers more than this many live ticks while replaying. Default 5000. */
  readonly maxBufferedTicks?: number;
  /** Maximum scopes per connection. Default 64. */
  readonly maxScopesPerConnection?: number;
  /** Rows per replay query page. Default 500. */
  readonly replayPageSize?: number;
  /** Replays running at once; the rest wait their turn (reconnect storms). Default 8. */
  readonly maxConcurrentReplays?: number;
  readonly onEvent?: (event: SinvalHubEvent) => void;
}

export interface SinvalConnectRequest {
  readonly principal: SinvalPrincipal;
  readonly scopeKeys: readonly string[];
  /** The client's `Last-Event-ID`, if it is resuming. */
  readonly lastEventId?: string | null;
  readonly sink: SinvalSink;
}

/**
 * A registered, authorized subscription. Nothing is written to the sink until `start()`, so the
 * adapter can send its HTTP status and headers first.
 */
export interface SinvalConnection {
  readonly id: number;
  /** The scopes the connection currently holds (shrinks on revocation). */
  readonly scopes: readonly string[];
  /** Resolves with the reason once the connection is closed. */
  readonly closed: Promise<SinvalCloseReason>;
  start(): void;
  /** Close from the adapter side, typically because the client went away. */
  close(): void;
}

type SubState = 'pending' | 'replaying' | 'live' | 'closed';

interface Subscriber {
  readonly id: number;
  readonly principal: SinvalPrincipal;
  readonly scopes: Set<string>;
  readonly sink: SinvalSink;
  readonly from: SinvalCursor | null;
  readonly rawLastEventId: string | null;
  state: SubState;
  /** Every row of this subscriber's scopes visible in `covered` has been written to the sink. */
  covered: PgSnapshot | null;
  /** Id of the last frame written that carried one. */
  lastSentId: string | null;
  /** Live ticks held back while the connection is pending or replaying. */
  buffered: SinvalTick[];
  /** Scopes revoked before `start()`, reported once the stream opens. */
  revokedBeforeStart: string[];
  resolveClosed: (reason: SinvalCloseReason) => void;
}

/**
 * Re-read a subscriber's state after an await or a delivery that may have closed it. Going
 * through a function keeps TypeScript from narrowing on an earlier check.
 */
function stateOf(sub: Subscriber): SubState {
  return sub.state;
}

const DEFAULTS = {
  heartbeatMs: 15_000,
  highWaterBytes: 1024 * 1024,
  maxBufferedTicks: 5000,
  maxScopesPerConnection: 64,
  replayPageSize: 500,
  maxConcurrentReplays: 8,
} as const;

/**
 * Framework-agnostic SSE hub (ADR-004).
 *
 * Feed it the relay's ticks with `onTick` (`new SinvalPgRelay({ onTick: (t) => hub.onTick(t) })`)
 * and connect clients with `connect()`. Per connection it enforces tenant and scope isolation,
 * resumes from `Last-Event-ID` with an exact snapshot-diff replay (or `resync_required` past
 * retention), applies `sinval.revoked` control events before any hint of the same tick, and
 * evicts slow consumers instead of buffering without bound.
 *
 * One hub serves the connections of one process and needs every relay tick, contiguously. In one
 * process, feed it the relay directly; across pods, feed each pod's hub from
 * `SinvalRedisSubscriber` (`@sinvaljs/broker-redis`, ADR-006).
 */
export class SinvalHub {
  private readonly executor: QueryExecutor;
  private readonly schema: string;
  private readonly authorizeScopes: SinvalAuthorizeScopes;
  private readonly highWaterBytes: number;
  private readonly maxBufferedTicks: number;
  private readonly maxScopesPerConnection: number;
  private readonly replayPageSize: number;
  private readonly onEvent: ((event: SinvalHubEvent) => void) | undefined;

  private nextId = 1;
  private readonly subscribers = new Set<Subscriber>();
  /** tenantId -> scopeKey -> subscribers */
  private readonly byScope = new Map<string, Map<string, Set<Subscriber>>>();
  /** tenantId -> principalId -> subscribers */
  private readonly byPrincipal = new Map<string, Map<string, Set<Subscriber>>>();
  private readonly heartbeatTimer: ReturnType<typeof setInterval>;
  private readonly cursorCache = new WeakMap<PgSnapshot, string>();
  private activeReplays = 0;
  private readonly replayQueue: (() => void)[] = [];
  private readonly maxConcurrentReplays: number;
  private closedHub = false;

  constructor(options: SinvalHubOptions) {
    this.executor = options.executor;
    this.schema = options.schema ?? 'public';
    this.authorizeScopes = options.authorizeScopes;
    this.highWaterBytes = options.highWaterBytes ?? DEFAULTS.highWaterBytes;
    this.maxBufferedTicks = options.maxBufferedTicks ?? DEFAULTS.maxBufferedTicks;
    this.maxScopesPerConnection = options.maxScopesPerConnection ?? DEFAULTS.maxScopesPerConnection;
    this.replayPageSize = options.replayPageSize ?? DEFAULTS.replayPageSize;
    this.maxConcurrentReplays = options.maxConcurrentReplays ?? DEFAULTS.maxConcurrentReplays;
    this.onEvent = options.onEvent;
    const heartbeatMs = options.heartbeatMs ?? DEFAULTS.heartbeatMs;
    this.heartbeatTimer = setInterval(() => {
      this.heartbeat();
    }, heartbeatMs);
    this.heartbeatTimer.unref();
  }

  get connectionCount(): number {
    return this.subscribers.size;
  }

  /**
   * Register, authorize, and return a connection. Throws `SinvalCursorError` (bad
   * `Last-Event-ID`), `SinvalRequestError` (bad scopes) or `SinvalAuthorizationError`.
   */
  async connect(request: SinvalConnectRequest): Promise<SinvalConnection> {
    if (this.closedHub) {
      throw new Error('SinvalHub is closed.');
    }
    const { principal } = request;
    if (principal.tenantId.length === 0 || principal.principalId.length === 0) {
      throw new SinvalRequestError('tenantId and principalId must be non-empty.');
    }
    const scopeKeys = [...new Set(request.scopeKeys)];
    if (scopeKeys.length === 0) {
      throw new SinvalRequestError('At least one scope is required.');
    }
    if (scopeKeys.length > this.maxScopesPerConnection) {
      throw new SinvalRequestError(`At most ${this.maxScopesPerConnection} scopes per connection.`);
    }
    for (const key of scopeKeys) {
      if (key.length === 0 || key === SINVAL_ALL_SCOPES || key.length > 512) {
        throw new SinvalRequestError('Invalid scope key.');
      }
    }
    const raw = request.lastEventId?.trim() ?? '';
    const from = raw.length > 0 ? decodeCursor(raw) : null;

    let resolveClosed!: (reason: SinvalCloseReason) => void;
    const closed = new Promise<SinvalCloseReason>((resolve) => {
      resolveClosed = resolve;
    });
    const sub: Subscriber = {
      id: this.nextId++,
      principal,
      scopes: new Set(scopeKeys),
      sink: request.sink,
      from,
      rawLastEventId: from !== null ? raw : null,
      state: 'pending',
      covered: null,
      lastSentId: null,
      buffered: [],
      revokedBeforeStart: [],
      resolveClosed,
    };

    // Register BEFORE authorizing: a revocation that commits after the authorization read is then
    // guaranteed to reach this connection through a tick it buffers (ADR-004).
    this.register(sub);
    try {
      const allowed = new Set(await this.authorizeScopes(principal, scopeKeys));
      const denied = scopeKeys.filter((k) => !allowed.has(k));
      if (denied.length > 0) {
        throw new SinvalAuthorizationError(denied);
      }
    } catch (err) {
      this.unregister(sub);
      sub.state = 'closed';
      throw err;
    }

    this.onEvent?.({
      type: 'connected',
      connectionId: sub.id,
      tenantId: principal.tenantId,
      principalId: principal.principalId,
      scopes: scopeKeys,
      resumed: from !== null,
    });

    return {
      id: sub.id,
      get scopes() {
        return [...sub.scopes];
      },
      closed,
      start: () => {
        if (sub.state === 'pending') {
          sub.state = 'replaying';
          void this.run(sub);
        }
      },
      close: () => {
        this.closeSubscriber(sub, 'client', false);
      },
    };
  }

  /** Feed one relay tick. Synchronous and never throws, so it cannot stall the relay. */
  onTick(tick: SinvalTick): void {
    if (this.closedHub) {
      return;
    }
    switch (tick.kind) {
      case 'control':
        this.applyControlRows(tick.rows, null);
        return;
      case 'page':
      case 'resync_required':
        for (const sub of this.subscribers) {
          if (sub.state === 'pending' || sub.state === 'replaying') {
            sub.buffered.push(tick);
            if (sub.buffered.length > this.maxBufferedTicks) {
              this.closeSubscriber(sub, 'evicted_replay_backlog', true);
            }
          }
        }
        if (tick.kind === 'page') {
          this.deliverPage(tick, null);
        } else {
          for (const sub of this.subscribers) {
            if (sub.state === 'live') {
              this.deliverResync(sub, tick.curSnapshot);
            }
          }
        }
        return;
    }
  }

  /** Close every connection and stop the heartbeat. */
  close(): void {
    this.closedHub = true;
    clearInterval(this.heartbeatTimer);
    for (const sub of [...this.subscribers]) {
      this.closeSubscriber(sub, 'hub_closed', true);
    }
  }

  // ---------------------------------------------------------------------------------------------

  private async run(sub: Subscriber): Promise<void> {
    await this.acquireReplaySlot();
    const started = Date.now();
    try {
      if (stateOf(sub) !== 'replaying') {
        return; // Closed while waiting for a slot.
      }
      if (sub.revokedBeforeStart.length > 0) {
        this.writeFrames(sub, [{ kind: 'revoked', scopes: sub.revokedBeforeStart }]);
        if (sub.scopes.size === 0) {
          this.closeSubscriber(sub, 'revoked', true);
          return;
        }
      }
      const cur = await getCurrentSnapshot(this.executor);
      if (sub.from === null) {
        sub.covered = cur;
        this.writeFrames(sub, [{ kind: 'heartbeat', id: this.encode(cur) }]);
      } else {
        const outcome = await this.replay(sub, sub.from, sub.rawLastEventId!, cur);
        if (outcome === null) {
          return; // Closed during replay.
        }
        this.onEvent?.({
          type: 'replayed',
          connectionId: sub.id,
          hints: outcome.hints,
          outcome: outcome.kind,
          durationMs: Date.now() - started,
        });
      }
      // The replay covered everything up to `cur`; hand over to live delivery. This runs
      // synchronously, so no tick can slip in between draining the buffer and going live.
      if (stateOf(sub) !== 'replaying') {
        return;
      }
      sub.state = 'live';
      const buffered = sub.buffered;
      sub.buffered = [];
      for (const tick of buffered) {
        if (stateOf(sub) !== 'live') {
          break;
        }
        if (tick.kind === 'page') {
          this.deliverPage(tick, sub);
        } else if (tick.kind === 'resync_required') {
          this.deliverResync(sub, tick.curSnapshot);
        }
      }
    } catch (err) {
      this.onEvent?.({ type: 'error', connectionId: sub.id, error: err });
      this.closeSubscriber(sub, 'replay_failed', true);
    } finally {
      this.releaseReplaySlot();
    }
  }

  /**
   * Replay `(from, cur]` for one connection: control rows first (revocations committed while the
   * client was away), then its hints. Returns null if the connection closed meanwhile.
   */
  private async replay(
    sub: Subscriber,
    from: SinvalCursor,
    rawFrom: string,
    cur: PgSnapshot,
  ): Promise<{ kind: 'complete' | 'resync_required'; hints: number } | null> {
    const common = {
      schema: this.schema,
      tenantId: sub.principal.tenantId,
      pageSize: this.replayPageSize,
      at: cur,
    } as const;

    for await (const step of streamReplayFromCursor(this.executor, from, {
      ...common,
      rowKind: 'control',
    })) {
      if (step.kind === 'page') {
        this.applyControlRows(step.rows, sub);
      } else if (step.kind === 'resync_required') {
        break; // The hint replay below reports it.
      }
      if (stateOf(sub) !== 'replaying') {
        return null;
      }
    }

    let hints = 0;
    const curId = this.encode(cur);
    for await (const step of streamReplayFromCursor(this.executor, from, {
      ...common,
      rowKind: 'hints',
      scopeKeys: [...sub.scopes],
    })) {
      if (stateOf(sub) !== 'replaying') {
        return null;
      }
      if (step.kind === 'page') {
        // Filter again: a revocation may have removed scopes since the query started.
        const rows = step.rows.filter((r) => this.wants(sub, r));
        hints += rows.length;
        this.writeFrames(
          sub,
          hintFramesForPage(rows.map(toWireHint), { prev: rawFrom, cur: curId }, false),
        );
      } else if (step.kind === 'complete') {
        sub.covered = cur;
        // Moves the client's cursor to `cur`; until now every frame carried `rawFrom`.
        this.writeFrames(sub, [{ kind: 'heartbeat', id: curId }]);
        return { kind: 'complete', hints };
      } else {
        sub.covered = cur;
        this.writeFrames(sub, [
          {
            kind: 'resync_required',
            id: curId,
            reason: 'retention_expired',
            scopes: [...sub.scopes],
          },
        ]);
        this.onEvent?.({ type: 'resync_sent', connectionId: sub.id, reason: 'retention_expired' });
        return { kind: 'resync_required', hints };
      }
    }
    return sub.state === 'replaying' ? { kind: 'complete', hints } : null;
  }

  /**
   * Deliver one hint page to live subscribers (all of them, or just `only` when draining its
   * buffer). Implements the per-frame cursor rule: frames carry the subscriber's previous cursor,
   * and only the last frame of the final page carries the tick's `cur`.
   */
  private deliverPage(tick: Extract<SinvalTick, { kind: 'page' }>, only: Subscriber | null): void {
    // Ticks must arrive contiguously: each starts at or before what a subscriber already has. One
    // that starts past it means rows in between were never delivered (a broken broker feed): say
    // so with a resync rather than move the cursor over them.
    for (const sub of only !== null ? [only] : this.subscribers) {
      if (sub.state === 'live' && !isSnapshotLeq(tick.prevSnapshot, sub.covered!)) {
        this.deliverResync(sub, tick.prevSnapshot, 'broker_gap');
      }
    }
    const perSub = new Map<Subscriber, SinvalOutboxRow[]>();
    for (const row of tick.rows) {
      if (isControlEventType(row.eventType)) {
        continue; // Defense in depth: the relay sends control rows separately.
      }
      const subs = this.byScope.get(row.tenantId)?.get(row.scopeKey);
      if (subs === undefined) {
        continue;
      }
      for (const sub of subs) {
        if ((only !== null && sub !== only) || sub.state !== 'live') {
          continue;
        }
        const covered = sub.covered!;
        if (isSnapshotLeq(tick.curSnapshot, covered) || isVisibleInSnapshot(row.txid, covered)) {
          continue; // Already delivered (by a replay that ran past this tick).
        }
        let list = perSub.get(sub);
        if (list === undefined) {
          list = [];
          perSub.set(sub, list);
        }
        list.push(row);
      }
    }

    const curId = this.encode(tick.curSnapshot);
    for (const [sub, rows] of perSub) {
      this.writeFrames(
        sub,
        hintFramesForPage(
          rows.map(toWireHint),
          { prev: this.encode(sub.covered!), cur: curId },
          tick.final,
        ),
      );
    }

    if (tick.final) {
      // Advance every live subscriber. Those without hints in this tick advance silently; the
      // next heartbeat carries their new cursor.
      const targets = only !== null ? [only] : this.subscribers;
      for (const sub of targets) {
        if (sub.state === 'live' && !isSnapshotLeq(tick.curSnapshot, sub.covered!)) {
          sub.covered = tick.curSnapshot;
        }
      }
    }
  }

  /**
   * Rows up to `cur` may be missing for this subscriber: the relay fell behind retention
   * (`retention_expired`), or the tick feed skipped a range (`broker_gap`).
   */
  private deliverResync(
    sub: Subscriber,
    cur: PgSnapshot,
    reason: 'retention_expired' | 'broker_gap' = 'retention_expired',
  ): void {
    if (isSnapshotLeq(cur, sub.covered!)) {
      return;
    }
    sub.covered = cur;
    this.writeFrames(sub, [
      { kind: 'resync_required', id: this.encode(cur), reason, scopes: [...sub.scopes] },
    ]);
    this.onEvent?.({ type: 'resync_sent', connectionId: sub.id, reason });
  }

  /**
   * Apply `sinval.revoked` rows to matching connections (all, or just `only`). Idempotent, and
   * applied to pending and replaying connections too, so rows are filtered by the reduced scope
   * set from then on.
   */
  private applyControlRows(rows: readonly SinvalOutboxRow[], only: Subscriber | null): void {
    for (const row of rows) {
      if (row.eventType !== SINVAL_REVOKE_EVENT || row.entityId === null) {
        continue;
      }
      const subs = this.byPrincipal.get(row.tenantId)?.get(row.entityId);
      if (subs === undefined) {
        continue;
      }
      for (const sub of [...subs]) {
        if (only !== null && sub !== only) {
          continue;
        }
        const removed =
          row.scopeKey === SINVAL_ALL_SCOPES
            ? [...sub.scopes]
            : sub.scopes.has(row.scopeKey)
              ? [row.scopeKey]
              : [];
        if (removed.length > 0) {
          this.revokeScopes(sub, removed);
        }
      }
    }
  }

  private revokeScopes(sub: Subscriber, removed: readonly string[]): void {
    const tenantScopes = this.byScope.get(sub.principal.tenantId);
    for (const key of removed) {
      sub.scopes.delete(key);
      const set = tenantScopes?.get(key);
      set?.delete(sub);
      if (set?.size === 0) {
        tenantScopes!.delete(key);
      }
    }
    this.onEvent?.({ type: 'revoked', connectionId: sub.id, scopes: removed });
    if (sub.state === 'pending') {
      sub.revokedBeforeStart.push(...removed);
      return;
    }
    this.writeFrames(sub, [{ kind: 'revoked', scopes: removed }]);
    if (sub.scopes.size === 0) {
      this.closeSubscriber(sub, 'revoked', true);
    }
  }

  private wants(sub: Subscriber, row: SinvalOutboxRow): boolean {
    return (
      row.tenantId === sub.principal.tenantId &&
      sub.scopes.has(row.scopeKey) &&
      !isControlEventType(row.eventType)
    );
  }

  private writeFrames(sub: Subscriber, frames: readonly SinvalSseFrame[]): void {
    if (frames.length === 0 || sub.state === 'closed' || sub.state === 'pending') {
      return;
    }
    let chunk = '';
    for (const frame of frames) {
      chunk += formatSseFrame(frame);
      if (frame.id !== undefined) {
        sub.lastSentId = frame.id;
      }
    }
    try {
      sub.sink.write(chunk);
    } catch (err) {
      this.onEvent?.({ type: 'error', connectionId: sub.id, error: err });
      this.closeSubscriber(sub, 'client', false);
      return;
    }
    if (sub.sink.bufferedBytes > this.highWaterBytes) {
      // The client is not reading fast enough. It reconnects with its last received id and
      // replays: nothing is lost, and the hub's memory stays bounded.
      this.closeSubscriber(sub, 'evicted_slow_consumer', true);
    }
  }

  private heartbeat(): void {
    for (const sub of this.subscribers) {
      if (sub.state === 'live') {
        const id = this.encode(sub.covered!);
        this.writeFrames(sub, [
          id !== sub.lastSentId ? { kind: 'heartbeat', id } : { kind: 'heartbeat' },
        ]);
      } else if (sub.state === 'replaying') {
        this.writeFrames(sub, [{ kind: 'heartbeat' }]);
      }
    }
  }

  private encode(snapshot: PgSnapshot): string {
    let id = this.cursorCache.get(snapshot);
    if (id === undefined) {
      id = encodeCursor(snapshot);
      this.cursorCache.set(snapshot, id);
    }
    return id;
  }

  private register(sub: Subscriber): void {
    this.subscribers.add(sub);
    const { tenantId, principalId } = sub.principal;
    let scopes = this.byScope.get(tenantId);
    if (scopes === undefined) {
      scopes = new Map();
      this.byScope.set(tenantId, scopes);
    }
    for (const key of sub.scopes) {
      let set = scopes.get(key);
      if (set === undefined) {
        set = new Set();
        scopes.set(key, set);
      }
      set.add(sub);
    }
    let principals = this.byPrincipal.get(tenantId);
    if (principals === undefined) {
      principals = new Map();
      this.byPrincipal.set(tenantId, principals);
    }
    let set = principals.get(principalId);
    if (set === undefined) {
      set = new Set();
      principals.set(principalId, set);
    }
    set.add(sub);
  }

  private unregister(sub: Subscriber): void {
    this.subscribers.delete(sub);
    const { tenantId, principalId } = sub.principal;
    const scopes = this.byScope.get(tenantId);
    if (scopes !== undefined) {
      for (const key of sub.scopes) {
        const set = scopes.get(key);
        set?.delete(sub);
        if (set?.size === 0) {
          scopes.delete(key);
        }
      }
      if (scopes.size === 0) {
        this.byScope.delete(tenantId);
      }
    }
    const principals = this.byPrincipal.get(tenantId);
    const set = principals?.get(principalId);
    set?.delete(sub);
    if (set?.size === 0) {
      principals!.delete(principalId);
      if (principals!.size === 0) {
        this.byPrincipal.delete(tenantId);
      }
    }
  }

  private closeSubscriber(sub: Subscriber, reason: SinvalCloseReason, closeSink: boolean): void {
    if (sub.state === 'closed') {
      return;
    }
    const wasPending = sub.state === 'pending';
    sub.state = 'closed';
    sub.buffered = [];
    this.unregister(sub);
    if (closeSink && !wasPending) {
      try {
        sub.sink.close();
      } catch {
        // Already closed by the client.
      }
    }
    this.onEvent?.({ type: 'closed', connectionId: sub.id, reason });
    sub.resolveClosed(reason);
  }

  private acquireReplaySlot(): Promise<void> {
    if (this.activeReplays < this.maxConcurrentReplays) {
      this.activeReplays += 1;
      return Promise.resolve();
    }
    return new Promise((resolve) => {
      this.replayQueue.push(() => {
        this.activeReplays += 1;
        resolve();
      });
    });
  }

  private releaseReplaySlot(): void {
    this.activeReplays -= 1;
    this.replayQueue.shift()?.();
  }
}

function toWireHint(row: SinvalOutboxRow): SinvalWireHint {
  return { scopeKey: row.scopeKey, eventType: row.eventType, entityId: row.entityId };
}
