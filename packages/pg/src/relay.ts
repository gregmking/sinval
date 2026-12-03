import {
  formatPgSnapshot,
  parsePgSnapshot,
  snapshotsEqual,
  type PgSnapshot,
  type SinvalOutboxRow,
} from '@sinvaljs/core';
import type { Client } from 'pg';
import type { QueryExecutor } from './executor.js';
import { DEFAULT_NOTIFY_CHANNEL, type SinvalWakeupMode } from './emit.js';
import {
  DEFAULT_AHEAD_PARTITIONS,
  DEFAULT_LOCK_TIMEOUT_MS,
  DEFAULT_TXID_SPAN,
  assertValidIdent,
  ensurePartitionHeadroom,
  pruneExpiredPartitions,
  type PartitionHeadroomResult,
  type PrunePartitionsResult,
} from './schema.js';
import {
  DEFAULT_PAGE_SIZE,
  getCurrentSnapshot,
  iterateDiff,
  readMinRetainedTxid,
} from './snapshot-queries.js';

/**
 * Output of one relay tick, delivered in order to `onTick`.
 *
 * A tick from `prevSnapshot` to `curSnapshot` is delivered as:
 * 1. zero or more `control` steps carrying the tick's reserved `sinval.*` rows (revocations), then
 * 2. one or more `page` steps carrying its ordinary hints, in pages of at most `pageSize` rows.
 *
 * Control rows come first because rows inside one tick are ordered by txid, not commit order: a
 * hint listed before a revocation may have committed after it. Applying every revocation of the
 * tick before any of its hints guarantees no hint that committed after a revocation reaches the
 * revoked subscriber (ADR-004).
 *
 * Only the page with `final: true` completes the tick: a consumer must not advance a subscriber's
 * cursor to `curSnapshot` before it (ADR-002, per-frame cursor rule). A final page may be empty:
 * the snapshot still advanced, which lets hubs move idle cursors forward.
 */
export type SinvalTick =
  | {
      readonly kind: 'control';
      readonly prevSnapshot: PgSnapshot;
      readonly curSnapshot: PgSnapshot;
      readonly rows: readonly SinvalOutboxRow[];
    }
  | {
      readonly kind: 'page';
      readonly prevSnapshot: PgSnapshot;
      readonly curSnapshot: PgSnapshot;
      readonly rows: readonly SinvalOutboxRow[];
      readonly final: boolean;
    }
  | {
      /**
       * The relay's own cursor fell behind `min_retained_txid` (for example it was down longer
       * than retention, or cleanup ran with `persistLeaderSnapshot: false`). Rows may be missing,
       * so every subscriber must resync.
       */
      readonly kind: 'resync_required';
      readonly prevSnapshot: PgSnapshot;
      readonly curSnapshot: PgSnapshot;
      readonly minRetainedTxid: bigint;
    };

export interface StreamTickOptions {
  readonly schema?: string;
  readonly pageSize?: number;
}

/**
 * Read one tick `(prev, cur]` from the outbox as the relay delivers it: control pages, then hint
 * pages ending with exactly one `final` page, or a single `resync_required` step if retention no
 * longer covers `prev`. The relay uses it for every tick; a broker subscriber uses it to fill a
 * gap in what it received (ADR-006).
 */
export async function* streamTick(
  executor: QueryExecutor,
  prev: PgSnapshot,
  cur: PgSnapshot,
  options: StreamTickOptions = {},
): AsyncGenerator<SinvalTick, void, undefined> {
  const schema = assertValidIdent(options.schema ?? 'public', 'schema name');
  const pageSize = options.pageSize ?? DEFAULT_PAGE_SIZE;
  let minRetained = await readMinRetainedTxid(executor, schema);
  if (prev.xmin >= minRetained) {
    const from = { kind: 'v1', snapshot: prev } as const;
    // Control rows (revocations) first: see SinvalTick.
    for await (const rows of iterateDiff(executor, from, cur, {
      schema,
      pageSize,
      rowKind: 'control',
    })) {
      yield { kind: 'control', prevSnapshot: prev, curSnapshot: cur, rows };
    }

    let pending: SinvalOutboxRow[] | null = null;
    for await (const rows of iterateDiff(executor, from, cur, {
      schema,
      pageSize,
      rowKind: 'hints',
    })) {
      // Hold one page back so the last one can be flagged `final`.
      if (pending !== null) {
        yield { kind: 'page', prevSnapshot: prev, curSnapshot: cur, rows: pending, final: false };
      }
      pending = rows;
    }
    // Re-check: cleanup may have advanced the horizon past `prev` while we were reading.
    minRetained = await readMinRetainedTxid(executor, schema);
    if (prev.xmin >= minRetained) {
      yield {
        kind: 'page',
        prevSnapshot: prev,
        curSnapshot: cur,
        rows: pending ?? [],
        final: true,
      };
      return;
    }
  }
  yield {
    kind: 'resync_required',
    prevSnapshot: prev,
    curSnapshot: cur,
    minRetainedTxid: minRetained,
  };
}

/** Structured operational events for logging and metrics. */
export type SinvalRelayEvent =
  | { readonly type: 'leader_acquired'; readonly snapshot: PgSnapshot }
  | { readonly type: 'connection_lost'; readonly error: unknown }
  | { readonly type: 'reconnected' }
  | { readonly type: 'headroom'; readonly result: PartitionHeadroomResult }
  | { readonly type: 'runway_low'; readonly runwayTxids: bigint; readonly thresholdTxids: bigint }
  | { readonly type: 'prune'; readonly result: PrunePartitionsResult };

export interface SinvalPgRelayOptions {
  /**
   * Dedicated session-mode `pg.Client` (NOT a PgBouncer transaction-pooled client: session
   * advisory locks and `LISTEN` need session affinity; ADR-002). If this connection is lost the
   * relay stops and reports the error through `onError`. Provide `connect` instead to let the
   * relay reconnect on its own.
   */
  readonly sessionClient?: Client;
  /** Factory for a connected session-mode `pg.Client`, used initially and after connection loss. */
  readonly connect?: () => Promise<Client>;
  readonly schema?: string;
  /** Wakeup mode: `'poll'` (default) or `'notify'`. */
  readonly wakeup?: SinvalWakeupMode;
  readonly notifyChannel?: string;
  /** Active poll interval in ms when events are flowing. Defaults to 25ms. */
  readonly minPollMs?: number;
  /** Maximum idle poll backoff in ms. Defaults to 250ms. */
  readonly maxPollMs?: number;
  /** Maximum rows per `onTick` page. Defaults to 1000. */
  readonly pageSize?: number;
  /** Acquire a session advisory lock so only one leader drains the outbox. Defaults to true. */
  readonly useAdvisoryLock?: boolean;
  /** 64-bit advisory lock key. Defaults to 0x73696e76616c (ASCII "sinval"). */
  readonly advisoryLockKey?: bigint;
  /**
   * Persist `leader_snapshot` in `sinval_meta` after completed ticks. Defaults to true.
   * Partition cleanup never drops rows above the persisted leader snapshot, so turning this off
   * removes that protection.
   */
  readonly persistLeaderSnapshot?: boolean;
  /**
   * Ticks that delivered nothing persist `leader_snapshot` at most this often, in ms. Default
   * 10_000. Persisting is itself a write that moves the snapshot, so persisting after every
   * empty tick kept an idle relay ticking forever. A staler snapshot only means a new leader
   * re-reads a range with no rows, and cleanup keeps a little more.
   */
  readonly idlePersistMs?: number;
  /**
   * Partition maintenance cadence (create runway, drop expired partitions) in ms. Defaults to
   * 60_000. `null` disables it, in which case you must run `ensurePartitionHeadroom` and
   * `pruneExpiredPartitions` yourself: with no default partition, running out of partitions makes
   * every `emit()` (and so the caller's transaction) fail.
   */
  readonly maintenanceIntervalMs?: number | null;
  readonly txidSpan?: bigint;
  readonly aheadPartitions?: number;
  /** Retention for disconnected-client catch-up. Defaults to 1 hour. */
  readonly retainForMs?: number;
  readonly retainMinTxids?: bigint;
  /** `lock_timeout` for partition attach/detach. Defaults to 1000ms. */
  readonly lockTimeoutMs?: number;
  /** `statement_timeout` for partition detach. Defaults to 5000ms. */
  readonly statementTimeoutMs?: number;
  readonly onTick: (tick: SinvalTick) => Promise<void> | void;
  readonly onError?: (err: unknown) => void;
  readonly onEvent?: (event: SinvalRelayEvent) => void;
}

const DEFAULT_ADVISORY_LOCK_KEY = 0x73696e76616cn;
const DEFAULT_MAINTENANCE_INTERVAL_MS = 60_000;
const DEFAULT_RETAIN_FOR_MS = 60 * 60 * 1000;

/** SQLSTATEs meaning the server ended this session (admin_shutdown, crash_shutdown, cannot_connect_now). */
const SESSION_LOST_CODES = new Set(['57P01', '57P02', '57P03']);

class ConnectionLostError extends Error {
  constructor(cause: unknown) {
    super('sinval relay session connection was lost.', { cause });
    this.name = 'ConnectionLostError';
  }
}

/**
 * Snapshot-diff PostgreSQL outbox relay (ADR-002).
 *
 * Uses PgQ-style `(prevSnapshot, curSnapshot)` diffs over `xid8`, avoiding both sequence
 * commit-order gaps and unbounded speculative dedup buffers. Delivery to `onTick` is
 * at-least-once across crashes and failover, and exactly-once otherwise.
 */
export class SinvalPgRelay {
  private client: Client | null;
  private clientBroken = false;
  private readonly connectFactory: (() => Promise<Client>) | undefined;
  private readonly schema: string;
  private readonly wakeup: SinvalWakeupMode;
  private readonly notifyChannel: string;
  private readonly minPollMs: number;
  private readonly maxPollMs: number;
  private readonly pageSize: number;
  private readonly useAdvisoryLock: boolean;
  private readonly advisoryLockKey: bigint;
  private readonly persistLeaderSnapshot: boolean;
  private readonly idlePersistMs: number;
  private readonly maintenanceIntervalMs: number | null;
  private readonly txidSpan: bigint;
  private readonly aheadPartitions: number;
  private readonly retainForMs: number;
  private readonly retainMinTxids: bigint;
  private readonly lockTimeoutMs: number;
  private readonly statementTimeoutMs: number | undefined;
  private readonly onTick: (tick: SinvalTick) => Promise<void> | void;
  private readonly onError: ((err: unknown) => void) | undefined;
  private readonly onEvent: ((event: SinvalRelayEvent) => void) | undefined;

  private prevSnapshot: PgSnapshot | null = null;
  private running = false;
  private holdingLock = false;
  private listening = false;
  private currentDelayMs: number;
  private wakeResolve: (() => void) | null = null;
  private loopPromise: Promise<void> | null = null;
  private lastMaintenanceAt = 0;
  private lastPersistAt = 0;
  /** Upper edge of contiguous partition coverage from the last headroom check. */
  private runwayEdge: bigint | null = null;

  private readonly onNotification = (msg: { channel: string }): void => {
    if (msg.channel === this.notifyChannel) {
      this.wakeNow();
    }
  };

  private readonly onClientError = (err: unknown): void => {
    // Without a listener, node-postgres' 'error' event would crash the process.
    this.clientBroken = true;
    this.onEvent?.({ type: 'connection_lost', error: err });
    this.wakeNow();
  };

  private readonly onClientEnd = (): void => {
    this.clientBroken = true;
    this.wakeNow();
  };

  constructor(options: SinvalPgRelayOptions) {
    if ((options.sessionClient === undefined) === (options.connect === undefined)) {
      throw new Error('Provide exactly one of `sessionClient` or `connect`.');
    }
    this.client = options.sessionClient ?? null;
    this.connectFactory = options.connect;
    this.schema = assertValidIdent(options.schema ?? 'public', 'schema name');
    this.wakeup = options.wakeup ?? 'poll';
    this.notifyChannel = assertValidIdent(
      options.notifyChannel ?? DEFAULT_NOTIFY_CHANNEL,
      'notify channel',
    );
    this.minPollMs = options.minPollMs ?? 25;
    this.maxPollMs = options.maxPollMs ?? 250;
    this.pageSize = options.pageSize ?? DEFAULT_PAGE_SIZE;
    this.useAdvisoryLock = options.useAdvisoryLock ?? true;
    this.advisoryLockKey = options.advisoryLockKey ?? DEFAULT_ADVISORY_LOCK_KEY;
    this.persistLeaderSnapshot = options.persistLeaderSnapshot ?? true;
    this.idlePersistMs = options.idlePersistMs ?? 10_000;
    this.maintenanceIntervalMs =
      options.maintenanceIntervalMs === undefined
        ? DEFAULT_MAINTENANCE_INTERVAL_MS
        : options.maintenanceIntervalMs;
    this.txidSpan = options.txidSpan ?? DEFAULT_TXID_SPAN;
    this.aheadPartitions = options.aheadPartitions ?? DEFAULT_AHEAD_PARTITIONS;
    this.retainForMs = options.retainForMs ?? DEFAULT_RETAIN_FOR_MS;
    this.retainMinTxids = options.retainMinTxids ?? 0n;
    this.lockTimeoutMs = options.lockTimeoutMs ?? DEFAULT_LOCK_TIMEOUT_MS;
    this.statementTimeoutMs = options.statementTimeoutMs;
    this.onTick = options.onTick;
    this.onError = options.onError;
    this.onEvent = options.onEvent;
    this.currentDelayMs = this.minPollMs;
    if (this.client) {
      this.attachClient(this.client);
    }
  }

  get lastSnapshot(): PgSnapshot | null {
    return this.prevSnapshot;
  }

  /** True only while this relay holds a healthy session and (if enabled) the advisory lock. */
  get isLeader(): boolean {
    if (this.client === null || this.clientBroken) {
      return false;
    }
    return !this.useAdvisoryLock || this.holdingLock;
  }

  get isRunning(): boolean {
    return this.running;
  }

  /**
   * Initialize `prevSnapshot` from `sinval_meta.leader_snapshot` (or the current PostgreSQL
   * snapshot on first boot).
   */
  async initializeCursor(): Promise<PgSnapshot> {
    const client = await this.ensureClient();
    const res = await client.query<{ leader_snapshot: string | null }>(
      `SELECT leader_snapshot::text AS leader_snapshot
       FROM "${this.schema}"."sinval_meta"
       WHERE id = 1`,
    );
    const saved = res.rows[0]?.leader_snapshot ?? null;
    if (saved !== null) {
      this.prevSnapshot = parsePgSnapshot(saved);
      return this.prevSnapshot;
    }
    const cur = await getCurrentSnapshot(client);
    this.prevSnapshot = cur;
    if (this.persistLeaderSnapshot) {
      await this.persistSnapshot(cur);
    }
    return cur;
  }

  /**
   * Execute one snapshot-diff tick, delivering pages to `onTick`. Returns the number of rows
   * delivered, or `null` if the snapshot did not advance.
   */
  async tickOnce(): Promise<number | null> {
    if (this.prevSnapshot === null) {
      await this.initializeCursor();
    }
    const client = await this.ensureClient();
    const prev = this.prevSnapshot!;
    const cur = await getCurrentSnapshot(client);
    if (snapshotsEqual(prev, cur)) {
      return null;
    }

    let delivered = 0;
    let resync = false;
    for await (const step of streamTick(client, prev, cur, {
      schema: this.schema,
      pageSize: this.pageSize,
    })) {
      await this.onTick(step);
      if (step.kind === 'resync_required') {
        resync = true;
      } else {
        delivered += step.rows.length;
      }
    }
    await this.advanceTo(cur, delivered > 0 || resync);
    return delivered;
  }

  start(): Promise<void> {
    if (!this.running) {
      this.running = true;
      this.loopPromise = this.runLoop();
    }
    return Promise.resolve();
  }

  async stop(): Promise<void> {
    if (!this.running) {
      return;
    }
    this.running = false;
    this.wakeNow();

    if (this.loopPromise) {
      await this.loopPromise;
      this.loopPromise = null;
    }

    const client = this.client;
    if (client !== null && !this.clientBroken) {
      if (this.listening) {
        try {
          await client.query(`UNLISTEN "${this.notifyChannel}"`);
        } catch {
          // The session may already be closing.
        }
      }
      if (this.holdingLock) {
        try {
          await client.query('SELECT pg_advisory_unlock($1::bigint)', [
            this.advisoryLockKey.toString(),
          ]);
        } catch {
          // Session termination releases advisory locks automatically.
        }
      }
    }
    this.listening = false;
    this.holdingLock = false;
  }

  private attachClient(client: Client): void {
    client.on('error', this.onClientError);
    client.on('end', this.onClientEnd);
    client.on('notification', this.onNotification);
  }

  private detachClient(client: Client): void {
    client.off('error', this.onClientError);
    client.off('end', this.onClientEnd);
    client.off('notification', this.onNotification);
  }

  private async ensureClient(): Promise<Client> {
    if (this.clientBroken) {
      throw new ConnectionLostError(undefined);
    }
    if (this.client !== null) {
      return this.client;
    }
    if (!this.connectFactory) {
      throw new Error('sinval relay has no session connection.');
    }
    const client = await this.connectFactory();
    this.attachClient(client);
    this.client = client;
    this.clientBroken = false;
    return client;
  }

  /** Drop all session state after the connection died; leadership must be re-acquired. */
  private handleConnectionLost(err: unknown): void {
    const client = this.client;
    if (client !== null) {
      this.detachClient(client);
      // Keep a no-op listener so a late 'error' on the dead socket cannot crash the process.
      client.on('error', () => undefined);
      client.end().catch(() => undefined);
    }
    this.client = null;
    this.clientBroken = false;
    this.holdingLock = false;
    this.listening = false;
    this.prevSnapshot = null;
    this.runwayEdge = null;
    if (!(err instanceof ConnectionLostError)) {
      this.onEvent?.({ type: 'connection_lost', error: err });
    }
  }

  private isConnectionLoss(err: unknown): boolean {
    if (this.clientBroken || err instanceof ConnectionLostError) {
      return true;
    }
    const code = (err as { code?: unknown } | null)?.code;
    return typeof code === 'string' && SESSION_LOST_CODES.has(code);
  }

  private async advanceTo(cur: PgSnapshot, delivered: boolean): Promise<void> {
    this.prevSnapshot = cur;
    const now = Date.now();
    if (
      this.persistLeaderSnapshot &&
      (delivered || now - this.lastPersistAt >= this.idlePersistMs)
    ) {
      await this.persistSnapshot(cur);
      this.lastPersistAt = now;
    }
  }

  private wakeNow(): void {
    const resolve = this.wakeResolve;
    if (resolve) {
      this.wakeResolve = null;
      resolve();
    }
  }

  private async sleep(ms: number): Promise<void> {
    if (!this.running) {
      return;
    }
    await new Promise<void>((resolve) => {
      const done = (): void => {
        clearTimeout(timer);
        resolve();
      };
      const timer = setTimeout(() => {
        if (this.wakeResolve === done) {
          this.wakeResolve = null;
        }
        resolve();
      }, ms);
      this.wakeResolve = done;
    });
  }

  private async ensureListening(client: Client): Promise<void> {
    if (this.wakeup === 'notify' && !this.listening) {
      await client.query(`LISTEN "${this.notifyChannel}"`);
      this.listening = true;
    }
  }

  private async tryAcquireLeaderLock(client: Client): Promise<boolean> {
    if (!this.useAdvisoryLock || this.holdingLock) {
      return true;
    }
    const res = await client.query<{ acquired: boolean }>(
      'SELECT pg_try_advisory_lock($1::bigint) AS acquired',
      [this.advisoryLockKey.toString()],
    );
    if (res.rows[0]?.acquired !== true) {
      return false;
    }
    this.holdingLock = true;
    // Resume from the persisted snapshot so failover re-delivers rather than skips.
    this.prevSnapshot = null;
    const snap = await this.initializeCursor();
    this.onEvent?.({ type: 'leader_acquired', snapshot: snap });
    return true;
  }

  private async persistSnapshot(snap: PgSnapshot): Promise<void> {
    const client = await this.ensureClient();
    await client.query(
      `UPDATE "${this.schema}"."sinval_meta"
       SET leader_snapshot = $1::pg_snapshot, updated_at = now()
       WHERE id = 1`,
      [formatPgSnapshot(snap)],
    );
  }

  private async runHeadroom(client: Client): Promise<void> {
    const result = await ensurePartitionHeadroom(client, {
      schema: this.schema,
      txidSpan: this.txidSpan,
      aheadPartitions: this.aheadPartitions,
      lockTimeoutMs: this.lockTimeoutMs,
    });
    this.runwayEdge = result.currentTxid + result.runwayTxids;
    this.onEvent?.({ type: 'headroom', result });
    if (result.runwayTxids < this.txidSpan) {
      this.onEvent?.({
        type: 'runway_low',
        runwayTxids: result.runwayTxids,
        thresholdTxids: this.txidSpan,
      });
    }
  }

  private async maybeRunMaintenance(client: Client): Promise<void> {
    if (this.maintenanceIntervalMs === null) {
      return;
    }
    const now = Date.now();
    const intervalDue = now - this.lastMaintenanceAt >= this.maintenanceIntervalMs;
    // Top up runway as soon as half of it is used, not just on the interval (ADR-003).
    const cur = this.prevSnapshot;
    const halfRunway = this.txidSpan * BigInt(Math.max(1, Math.ceil(this.aheadPartitions / 2)));
    const runwayDue =
      this.runwayEdge === null || (cur !== null && cur.xmax + halfRunway >= this.runwayEdge);

    if (!intervalDue && !runwayDue) {
      return;
    }
    await this.runHeadroom(client);
    if (!intervalDue) {
      return;
    }
    this.lastMaintenanceAt = now;
    const result = await pruneExpiredPartitions(client, {
      schema: this.schema,
      retainForMs: this.retainForMs,
      retainMinTxids: this.retainMinTxids,
      lockTimeoutMs: this.lockTimeoutMs,
      ...(this.statementTimeoutMs !== undefined
        ? { statementTimeoutMs: this.statementTimeoutMs }
        : {}),
      ...(this.prevSnapshot ? { safeLeaderXmin: this.prevSnapshot.xmin } : {}),
    });
    this.onEvent?.({ type: 'prune', result });
  }

  private async runLoop(): Promise<void> {
    let reconnectDelayMs = this.minPollMs;
    while (this.running) {
      try {
        const wasDisconnected = this.client === null;
        const client = await this.ensureClient();
        if (wasDisconnected) {
          this.onEvent?.({ type: 'reconnected' });
        }
        reconnectDelayMs = this.minPollMs;

        if (!(await this.tryAcquireLeaderLock(client))) {
          await this.sleep(this.maxPollMs);
          continue;
        }
        await this.ensureListening(client);

        const delivered = await this.tickOnce();
        await this.maybeRunMaintenance(client);

        this.currentDelayMs =
          delivered !== null && delivered > 0
            ? this.minPollMs
            : Math.min(this.maxPollMs, Math.ceil(this.currentDelayMs * 1.5));
      } catch (err) {
        if (this.isConnectionLoss(err)) {
          this.handleConnectionLost(err);
          if (!this.connectFactory) {
            // A fixed client cannot be replaced: stop loudly rather than spin on a dead socket.
            this.running = false;
            this.onError?.(err);
            return;
          }
          await this.sleep(reconnectDelayMs);
          reconnectDelayMs = Math.min(reconnectDelayMs * 2, 5000);
          continue;
        }
        this.onError?.(err);
        this.currentDelayMs = this.maxPollMs;
      }

      await this.sleep(this.currentDelayMs);
    }
  }
}
