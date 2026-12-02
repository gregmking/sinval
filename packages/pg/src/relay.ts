import {
  formatPgSnapshot,
  parsePgSnapshot,
  snapshotsEqual,
  type PgSnapshot,
  type SinvalOutboxRow,
} from '@sinval/core';
import { type Client } from 'pg';
import { DEFAULT_NOTIFY_CHANNEL, type SinvalWakeupMode } from './emit.js';
import {
  DEFAULT_AHEAD_PARTITIONS,
  DEFAULT_TXID_SPAN,
  assertValidIdent,
  ensurePartitionHeadroom,
  pruneExpiredPartitions,
} from './schema.js';
import { getCurrentSnapshot, readSnapshotDiff } from './snapshot-queries.js';

export interface SinvalTick {
  readonly prevSnapshot: PgSnapshot;
  readonly curSnapshot: PgSnapshot;
  readonly rows: readonly SinvalOutboxRow[];
}

export interface SinvalPgRelayOptions {
  /**
   * Dedicated session-mode `pg.Client` (NOT a PgBouncer transaction-pooled client,
   * because session advisory locks and `LISTEN` require session affinity; ADR-002).
   */
  readonly sessionClient: Client;
  readonly schema?: string;
  /** Wakeup mode: `'poll'` (default) or `'notify'`. */
  readonly wakeup?: SinvalWakeupMode;
  readonly notifyChannel?: string;
  /** Active poll interval in ms when events are flowing. Defaults to 25ms. */
  readonly minPollMs?: number;
  /** Maximum idle poll backoff in ms. Defaults to 250ms. */
  readonly maxPollMs?: number;
  /** Acquire a session advisory lock so only one leader drains the outbox. Defaults to true. */
  readonly useAdvisoryLock?: boolean;
  /** 64-bit advisory lock key. Defaults to 73696e76616c (ASCII "sinval"). */
  readonly advisoryLockKey?: bigint;
  /** Persist `leader_snapshot` in `sinval_meta` after each non-empty tick. Defaults to true. */
  readonly persistLeaderSnapshot?: boolean;
  /** Optional automatic partition maintenance cadence in ms. Disabled when omitted. */
  readonly maintenanceIntervalMs?: number;
  readonly txidSpan?: bigint;
  readonly aheadPartitions?: number;
  readonly retainMinTxids?: bigint;
  readonly lockTimeoutMs?: number;
  readonly onTick: (tick: SinvalTick) => Promise<void> | void;
  readonly onError?: (err: unknown) => void;
}

const DEFAULT_ADVISORY_LOCK_KEY = 0x73696e76616cn;

/**
 * Snapshot-diff PostgreSQL outbox relay (ADR-002).
 *
 * Uses PgQ-style `(prevSnapshot, curSnapshot)` diffs over `xid8`, avoiding both
 * sequence commit-order gaps and unbounded speculative dedup buffers.
 */
export class SinvalPgRelay {
  private readonly client: Client;
  private readonly schema: string;
  private readonly wakeup: SinvalWakeupMode;
  private readonly notifyChannel: string;
  private readonly minPollMs: number;
  private readonly maxPollMs: number;
  private readonly useAdvisoryLock: boolean;
  private readonly advisoryLockKey: bigint;
  private readonly persistLeaderSnapshot: boolean;
  private readonly maintenanceIntervalMs: number | undefined;
  private readonly txidSpan: bigint;
  private readonly aheadPartitions: number;
  private readonly retainMinTxids: bigint;
  private readonly lockTimeoutMs: number;
  private readonly onTick: (tick: SinvalTick) => Promise<void> | void;
  private readonly onError: ((err: unknown) => void) | undefined;

  private prevSnapshot: PgSnapshot | null = null;
  private running = false;
  private holdingLock = false;
  private currentDelayMs: number;
  private wakeResolve: (() => void) | null = null;
  private loopPromise: Promise<void> | null = null;
  private lastMaintenanceAt = 0;

  private readonly onNotification = (msg: { channel: string }): void => {
    if (msg.channel === this.notifyChannel) {
      this.wakeNow();
    }
  };

  constructor(options: SinvalPgRelayOptions) {
    this.client = options.sessionClient;
    this.schema = assertValidIdent(options.schema ?? 'public', 'schema name');
    this.wakeup = options.wakeup ?? 'poll';
    this.notifyChannel = assertValidIdent(
      options.notifyChannel ?? DEFAULT_NOTIFY_CHANNEL,
      'notify channel',
    );
    this.minPollMs = options.minPollMs ?? 25;
    this.maxPollMs = options.maxPollMs ?? 250;
    this.useAdvisoryLock = options.useAdvisoryLock ?? true;
    this.advisoryLockKey = options.advisoryLockKey ?? DEFAULT_ADVISORY_LOCK_KEY;
    this.persistLeaderSnapshot = options.persistLeaderSnapshot ?? true;
    this.maintenanceIntervalMs = options.maintenanceIntervalMs;
    this.txidSpan = options.txidSpan ?? DEFAULT_TXID_SPAN;
    this.aheadPartitions = options.aheadPartitions ?? DEFAULT_AHEAD_PARTITIONS;
    this.retainMinTxids = options.retainMinTxids ?? 0n;
    this.lockTimeoutMs = options.lockTimeoutMs ?? 2000;
    this.onTick = options.onTick;
    this.onError = options.onError;
    this.currentDelayMs = this.minPollMs;
  }

  get lastSnapshot(): PgSnapshot | null {
    return this.prevSnapshot;
  }

  get isLeader(): boolean {
    return !this.useAdvisoryLock || this.holdingLock;
  }

  /**
   * Initialize `prevSnapshot` from `sinval_meta.leader_snapshot` (or current
   * PostgreSQL snapshot on first boot).
   */
  async initializeCursor(): Promise<PgSnapshot> {
    const res = await this.client.query<{ leader_snapshot: string | null }>(
      `SELECT leader_snapshot::text AS leader_snapshot
       FROM "${this.schema}"."sinval_meta"
       WHERE id = 1`,
    );
    const saved = res.rows[0]?.leader_snapshot ?? null;
    if (saved !== null) {
      this.prevSnapshot = parsePgSnapshot(saved);
      return this.prevSnapshot;
    }
    const cur = await getCurrentSnapshot(this.client);
    this.prevSnapshot = cur;
    if (this.persistLeaderSnapshot) {
      await this.persistSnapshot(cur);
    }
    return cur;
  }

  /**
   * Execute a single snapshot-diff poll tick. Returns `null` if the snapshot did
   * not advance since the previous tick.
   */
  async tickOnce(): Promise<SinvalTick | null> {
    if (this.prevSnapshot === null) {
      await this.initializeCursor();
    }
    const prev = this.prevSnapshot!;
    const cur = await getCurrentSnapshot(this.client);
    if (snapshotsEqual(prev, cur)) {
      return null;
    }

    const rows = await readSnapshotDiff(this.client, prev, cur, { schema: this.schema });
    const tick: SinvalTick = { prevSnapshot: prev, curSnapshot: cur, rows };
    await this.onTick(tick);

    this.prevSnapshot = cur;
    if (this.persistLeaderSnapshot) {
      await this.persistSnapshot(cur);
    }
    return tick;
  }

  async start(): Promise<void> {
    if (this.running) {
      return;
    }
    this.running = true;

    if (this.wakeup === 'notify') {
      this.client.on('notification', this.onNotification);
      await this.client.query(`LISTEN "${this.notifyChannel}"`);
    }

    this.loopPromise = this.runLoop();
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

    if (this.wakeup === 'notify') {
      this.client.off('notification', this.onNotification);
      try {
        await this.client.query(`UNLISTEN "${this.notifyChannel}"`);
      } catch {
        // Ignore teardown errors if the session socket is already closed.
      }
    }

    if (this.holdingLock) {
      this.holdingLock = false;
      try {
        await this.client.query('SELECT pg_advisory_unlock($1::bigint)', [
          this.advisoryLockKey.toString(),
        ]);
      } catch {
        // Session termination releases PostgreSQL advisory locks automatically.
      }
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
      const timer = setTimeout(() => {
        if (this.wakeResolve === done) {
          this.wakeResolve = null;
        }
        resolve();
      }, ms);
      const done = (): void => {
        clearTimeout(timer);
        resolve();
      };
      this.wakeResolve = done;
    });
  }

  private async tryAcquireLeaderLock(): Promise<boolean> {
    if (!this.useAdvisoryLock) {
      return true;
    }
    if (this.holdingLock) {
      return true;
    }
    const res = await this.client.query<{ acquired: boolean }>(
      'SELECT pg_try_advisory_lock($1::bigint) AS acquired',
      [this.advisoryLockKey.toString()],
    );
    const acquired = res.rows[0]?.acquired === true;
    if (acquired) {
      this.holdingLock = true;
      // Reload persisted snapshot on leadership acquisition for clean failover.
      this.prevSnapshot = null;
      await this.initializeCursor();
    }
    return acquired;
  }

  private async persistSnapshot(snap: PgSnapshot): Promise<void> {
    await this.client.query(
      `UPDATE "${this.schema}"."sinval_meta"
       SET leader_snapshot = $1::pg_snapshot, updated_at = now()
       WHERE id = 1`,
      [formatPgSnapshot(snap)],
    );
  }

  private async maybeRunMaintenance(): Promise<void> {
    if (this.maintenanceIntervalMs === undefined) {
      return;
    }
    const now = Date.now();
    if (now - this.lastMaintenanceAt < this.maintenanceIntervalMs) {
      return;
    }
    this.lastMaintenanceAt = now;
    await ensurePartitionHeadroom(this.client, {
      schema: this.schema,
      txidSpan: this.txidSpan,
      aheadPartitions: this.aheadPartitions,
    });
    await pruneExpiredPartitions(this.client, {
      schema: this.schema,
      retainMinTxids: this.retainMinTxids,
      lockTimeoutMs: this.lockTimeoutMs,
      ...(this.prevSnapshot ? { safeLeaderXmin: this.prevSnapshot.xmin } : {}),
    });
  }

  private async runLoop(): Promise<void> {
    while (this.running) {
      try {
        const isLeader = await this.tryAcquireLeaderLock();
        if (!isLeader) {
          await this.sleep(this.maxPollMs);
          continue;
        }

        const tick = await this.tickOnce();
        await this.maybeRunMaintenance();

        if (tick !== null && tick.rows.length > 0) {
          this.currentDelayMs = this.minPollMs;
        } else {
          this.currentDelayMs = Math.min(this.maxPollMs, Math.ceil(this.currentDelayMs * 1.5));
        }
      } catch (err) {
        if (this.onError) {
          this.onError(err);
        }
        this.currentDelayMs = this.maxPollMs;
      }

      await this.sleep(this.currentDelayMs);
    }
  }
}
