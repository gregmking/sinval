import { isSnapshotLeq, snapshotsEqual, type PgSnapshot } from '@sinvaljs/core';
import {
  DEFAULT_PAGE_SIZE,
  getCurrentSnapshot,
  streamTick,
  type QueryExecutor,
  type SinvalTick,
} from '@sinvaljs/pg';
import { completesTick, decodeStreamStep } from './codec.js';
import {
  DEFAULT_STREAM_KEY,
  parseEntries,
  parseXread,
  streamIdTime,
  type SinvalRedisBlockingClient,
} from './redis.js';

export type SinvalSubscriberEvent =
  | { readonly type: 'started'; readonly snapshot: PgSnapshot; readonly streamId: string }
  | {
      /**
       * Part of the feed was missing or unreadable, and the subscriber read the range from
       * PostgreSQL instead. `reason`: `gap` (entries trimmed or lost, or a tick started past what
       * was delivered), `malformed` (an entry that failed validation), `idle` (no entry for
       * `idleCheckMs`; usually zero rows).
       */
      readonly type: 'filled';
      readonly reason: 'gap' | 'malformed' | 'idle';
      readonly from: PgSnapshot;
      readonly to: PgSnapshot;
      readonly rows: number;
    }
  | { readonly type: 'redis_error'; readonly error: unknown; readonly retryInMs: number }
  | { readonly type: 'fill_error'; readonly error: unknown; readonly retryInMs: number }
  | { readonly type: 'stopped' };

export interface SinvalRedisSubscriberOptions {
  /** A dedicated connection: `XREAD BLOCK` holds it while waiting. */
  readonly redis: SinvalRedisBlockingClient;
  /** PostgreSQL pool, to fill gaps from the outbox (any role that can read it). */
  readonly executor: QueryExecutor;
  readonly schema?: string;
  readonly streamKey?: string;
  /** Receives the tick feed, contiguous and in order. Normally `(t) => hub.onTick(t)`. */
  readonly onTick: (tick: SinvalTick) => void;
  /** `XREAD BLOCK` timeout in ms. Default 2000. */
  readonly blockMs?: number;
  /** Entries per read. Default 100. */
  readonly count?: number;
  /** Rows per page when filling a gap from PostgreSQL. Default 1000. */
  readonly pageSize?: number;
  /** Retry backoff after a Redis or PostgreSQL error, in ms. Defaults 100 and 5000. */
  readonly retryMinMs?: number;
  readonly retryMaxMs?: number;
  readonly onEvent?: (event: SinvalSubscriberEvent) => void;
  /**
   * With no entry for this long (ms), bring the feed up to date from PostgreSQL anyway. Covers a
   * stream that vanished (Redis restarted without persistence) after a tick was written and before
   * this pod read it, on a database that then went quiet: no later entry would reveal the gap.
   * Costs one diff query per interval while idle. Default 30_000; null disables.
   */
  readonly idleCheckMs?: number | null;
  /**
   * Reads one tick from the outbox. Defaults to `streamTick` over `executor`; tests replace it
   * with an in-memory outbox.
   */
  readonly readTick?: (prev: PgSnapshot, cur: PgSnapshot) => AsyncIterable<SinvalTick>;
  /** Defaults to `getCurrentSnapshot(executor)`. */
  readonly currentSnapshot?: () => Promise<PgSnapshot>;
}

interface TickPosition {
  readonly prev: PgSnapshot;
  readonly cur: PgSnapshot;
  next: number;
}

/**
 * Reads the leader's tick stream on one pod and feeds that pod's hub (ADR-006).
 *
 * Each pod runs one, with plain `XREAD` (never a consumer group: `XREADGROUP` would hand each
 * entry to one pod only, and clients on the other pods would miss it).
 *
 * The feed it produces is contiguous: every tick it passes on starts at or before `lastSnapshot`,
 * the end of the last tick it completed. Whatever Redis lost (trimmed entries, a leader that died
 * mid-tick, a corrupt entry), the subscriber reads that range from the PostgreSQL outbox instead.
 * Redis is a fast path for the outbox, never the source of truth.
 */
export class SinvalRedisSubscriber {
  private readonly redis: SinvalRedisBlockingClient;
  private readonly streamKey: string;
  private readonly onTick: (tick: SinvalTick) => void;
  private readonly blockMs: number;
  private readonly count: number;
  private readonly retryMinMs: number;
  private readonly retryMaxMs: number;
  private readonly idleCheckMs: number | null;
  private readonly onEvent: ((event: SinvalSubscriberEvent) => void) | undefined;
  private readonly readTick: (prev: PgSnapshot, cur: PgSnapshot) => AsyncIterable<SinvalTick>;
  private readonly currentSnapshot: () => Promise<PgSnapshot>;

  private lastId = '0-0';
  private lastCur: PgSnapshot | null = null;
  /** The tick being passed on, entry by entry. */
  private inTick: TickPosition | null = null;
  private running = false;
  private loop: Promise<void> | null = null;
  private wake: (() => void) | null = null;
  private lastEntryTime = 0;
  /** Last time an entry was read or an idle check ran (ms). */
  private lastProgressAt = 0;
  private counters = { entries: 0, fills: 0, filledRows: 0, skipped: 0 };

  constructor(options: SinvalRedisSubscriberOptions) {
    this.redis = options.redis;
    this.streamKey = options.streamKey ?? DEFAULT_STREAM_KEY;
    this.onTick = options.onTick;
    this.blockMs = options.blockMs ?? 2000;
    this.count = options.count ?? 100;
    this.retryMinMs = options.retryMinMs ?? 100;
    this.retryMaxMs = options.retryMaxMs ?? 5000;
    this.idleCheckMs = options.idleCheckMs === undefined ? 30_000 : options.idleCheckMs;
    this.onEvent = options.onEvent;
    const schema = options.schema ?? 'public';
    const pageSize = options.pageSize ?? DEFAULT_PAGE_SIZE;
    this.readTick =
      options.readTick ??
      ((prev, cur) => streamTick(options.executor, prev, cur, { schema, pageSize }));
    this.currentSnapshot = options.currentSnapshot ?? (() => getCurrentSnapshot(options.executor));
  }

  /** End of the last tick passed on in full: everything committed by then has been fed. */
  get lastSnapshot(): PgSnapshot | null {
    return this.lastCur;
  }

  /** When the last entry read was added to the stream (ms since epoch), or 0. */
  get lastEntryAt(): number {
    return this.lastEntryTime;
  }

  get stats(): Readonly<{ entries: number; fills: number; filledRows: number; skipped: number }> {
    return { ...this.counters };
  }

  /**
   * Take the starting point and begin reading. Resolves once the starting point is set: start the
   * subscriber before the hub accepts connections, so every connection's starting snapshot is at
   * or after it.
   */
  async start(): Promise<void> {
    if (this.running) {
      return;
    }
    // A restart resumes where the feed stopped; a fill covers whatever was trimmed meanwhile.
    if (this.lastCur === null) {
      // Stream position first, snapshot second. Every tick that ends past the snapshot took its
      // end snapshot later still, so it was published after the position: nothing is skipped,
      // and nothing needs a fill. (The other order leaves a window where a tick is published
      // between the two reads and only a fill recovers it.)
      const latest = parseEntries(
        await this.redis.call('XREVRANGE', this.streamKey, '+', '-', 'COUNT', 1),
      );
      const snapshot = await this.currentSnapshot();
      this.lastId = latest[0]?.id ?? '0-0';
      this.lastCur = snapshot;
    }
    this.running = true;
    this.lastProgressAt = Date.now();
    this.onEvent?.({ type: 'started', snapshot: this.lastCur, streamId: this.lastId });
    this.loop = this.run();
  }

  async stop(): Promise<void> {
    if (!this.running) {
      return;
    }
    this.running = false;
    this.wake?.();
    try {
      this.redis.disconnect?.();
    } catch {
      // Already closed.
    }
    await this.loop;
    this.loop = null;
    this.onEvent?.({ type: 'stopped' });
  }

  /** Re-read after an await; a direct check would be narrowed by TypeScript. */
  private isRunning(): boolean {
    return this.running;
  }

  private async run(): Promise<void> {
    let delay = this.retryMinMs;
    while (this.running) {
      let raw: unknown;
      try {
        raw = await this.redis.call(
          'XREAD',
          'COUNT',
          this.count,
          'BLOCK',
          this.blockMs,
          'STREAMS',
          this.streamKey,
          this.lastId,
        );
      } catch (error) {
        if (!this.isRunning()) {
          return;
        }
        delay = await this.backoff(delay, (retryInMs) => {
          this.onEvent?.({ type: 'redis_error', error, retryInMs });
        });
        continue;
      }
      try {
        const entries = parseXread(raw);
        for (const entry of entries) {
          if (!this.isRunning()) {
            return;
          }
          await this.process(entry.fields);
          this.lastId = entry.id;
          this.lastEntryTime = streamIdTime(entry.id);
          this.lastProgressAt = Date.now();
          this.counters.entries += 1;
        }
        if (
          entries.length === 0 &&
          this.idleCheckMs !== null &&
          Date.now() - this.lastProgressAt >= this.idleCheckMs
        ) {
          this.lastProgressAt = Date.now();
          await this.fill(await this.currentSnapshot(), 'idle');
        }
        delay = this.retryMinMs;
      } catch (error) {
        // A PostgreSQL fill failed (or the reply was unreadable). Nothing past the failing entry
        // was passed on, and `lastId` still points before it: retry from there.
        if (!this.isRunning()) {
          return;
        }
        delay = await this.backoff(delay, (retryInMs) => {
          this.onEvent?.({ type: 'fill_error', error, retryInMs });
        });
      }
    }
  }

  private async process(fields: readonly unknown[]): Promise<void> {
    const decoded = decodeStreamStep(fields);
    const lastCur = this.lastCur!;
    if (decoded === null) {
      // Unreadable: we cannot tell what it covered. Bring the feed up to now from PostgreSQL;
      // later entries that overlap it are filtered as usual.
      await this.fill(await this.currentSnapshot(), 'malformed');
      return;
    }
    const { step, index } = decoded;
    const prev = step.prevSnapshot;
    const cur = step.curSnapshot;
    const done = completesTick(step);

    // 1. The next entry of the tick in progress.
    const pos = this.inTick;
    if (pos !== null && snapshotsEqual(pos.prev, prev) && snapshotsEqual(pos.cur, cur)) {
      if (index === pos.next) {
        this.pass(step, cur, done);
        return;
      }
      if (index < pos.next) {
        this.counters.skipped += 1; // Written twice; already passed on.
        return;
      }
      await this.fill(cur, 'gap'); // Entries of this tick are missing.
      return;
    }

    // 2. Nothing new: everything up to `cur` was already passed on. A stale or repeated tick (a
    //    leader that resumed from an older persisted snapshot), or the rest of a tick that was
    //    just filled from PostgreSQL.
    if (isSnapshotLeq(cur, lastCur)) {
      this.counters.skipped += 1;
      return;
    }

    // 3. A new tick that connects to what was passed on (it may overlap it; the hub filters rows
    //    a connection already has). Abandons any unfinished tick: a relay that failed mid-tick
    //    starts it again from the same `prev`.
    if (index === 0 && isSnapshotLeq(prev, lastCur)) {
      this.inTick = { prev, cur, next: 0 };
      this.pass(step, cur, done);
      return;
    }

    // 4. A gap: the tick starts past what was passed on, or we joined it midway. Fill up to its
    //    end; its remaining entries then fall under rule 2.
    await this.fill(cur, 'gap');
  }

  private pass(step: SinvalTick, cur: PgSnapshot, done: boolean): void {
    this.onTick(step);
    if (done) {
      this.lastCur = cur;
      this.inTick = null;
    } else {
      this.inTick!.next += 1;
    }
  }

  /** Pass on `(lastSnapshot, target]` read from the PostgreSQL outbox, as one tick. */
  private async fill(target: PgSnapshot, reason: 'gap' | 'malformed' | 'idle'): Promise<void> {
    const from = this.lastCur!;
    this.inTick = null;
    if (isSnapshotLeq(target, from)) {
      return;
    }
    // Streamed page by page. If a read fails midway, the pages already passed on were not final,
    // so no cursor moved; the retry passes the range on again (duplicates, never gaps).
    let rows = 0;
    for await (const step of this.readTick(from, target)) {
      this.onTick(step);
      if (step.kind !== 'resync_required') {
        rows += step.rows.length;
      }
    }
    this.lastCur = target;
    this.counters.fills += 1;
    this.counters.filledRows += rows;
    this.onEvent?.({ type: 'filled', reason, from, to: target, rows });
  }

  private async backoff(prevDelay: number, report: (retryInMs: number) => void): Promise<number> {
    // Decorrelated jitter, like the browser client's reconnects: pods that lost the same Redis
    // do not retry in step.
    const next = Math.min(
      this.retryMaxMs,
      this.retryMinMs + Math.random() * Math.max(0, prevDelay * 3 - this.retryMinMs),
    );
    report(Math.round(next));
    await new Promise<void>((resolve) => {
      const timer = setTimeout(done, next);
      function done(): void {
        clearTimeout(timer);
        resolve();
      }
      this.wake = done;
    });
    this.wake = null;
    return next;
  }
}
