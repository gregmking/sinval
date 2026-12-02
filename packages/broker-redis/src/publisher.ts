import { snapshotsEqual, type PgSnapshot } from '@sinvaljs/core';
import type { SinvalTick } from '@sinvaljs/pg';
import { encodeStreamStep } from './codec.js';
import { DEFAULT_STREAM_KEY, type SinvalRedisClient } from './redis.js';

export interface SinvalRedisPublisherOptions {
  readonly redis: SinvalRedisClient;
  /** Stream key. Default `sinval:ticks`. Give each sinval schema its own stream. */
  readonly streamKey?: string;
  /**
   * Approximate stream length cap (`XADD MAXLEN ~`). Default 10_000 entries. A pod that falls
   * further behind than this refills the gap from PostgreSQL, so the cap bounds Redis memory,
   * not correctness.
   */
  readonly maxLen?: number;
  /**
   * An idle relay still advances its snapshot every poll. Consecutive empty ticks are merged and
   * published at most this often (ms), so an idle database costs about one entry per interval
   * instead of one per poll. Default 1000. 0 publishes every tick.
   */
  readonly emptyTickFlushMs?: number;
  /** Errors from background flushes of merged empty ticks. */
  readonly onError?: (err: unknown) => void;
}

interface TickPosition {
  readonly prev: PgSnapshot;
  readonly cur: PgSnapshot;
  next: number;
}

/**
 * Publishes the relay leader's ticks to a Redis/Valkey stream (ADR-006). Pass `publish` as the
 * relay's `onTick`; every pod then reads the stream with `SinvalRedisSubscriber`.
 *
 * `publish` resolves once the entry is in Redis and rejects if it could not be written. The relay
 * then retries the tick from its last completed snapshot, so a failed write is repeated, never
 * skipped.
 */
export class SinvalRedisPublisher {
  private readonly redis: SinvalRedisClient;
  private readonly streamKey: string;
  private readonly maxLen: number;
  private readonly emptyTickFlushMs: number;
  private readonly onError: ((err: unknown) => void) | undefined;

  private position: TickPosition | null = null;
  /** Merged empty ticks not yet written. */
  private pendingEmpty: { prev: PgSnapshot; cur: PgSnapshot } | null = null;
  private flushTimer: ReturnType<typeof setTimeout> | null = null;
  private queue: Promise<void> = Promise.resolve();
  private closed = false;
  private entriesWritten = 0;

  constructor(options: SinvalRedisPublisherOptions) {
    this.redis = options.redis;
    this.streamKey = options.streamKey ?? DEFAULT_STREAM_KEY;
    this.maxLen = options.maxLen ?? 10_000;
    this.emptyTickFlushMs = options.emptyTickFlushMs ?? 1000;
    this.onError = options.onError;
    if (!Number.isInteger(this.maxLen) || this.maxLen < 1) {
      throw new Error('maxLen must be a positive integer.');
    }
  }

  /** Entries written to Redis so far. */
  get published(): number {
    return this.entriesWritten;
  }

  /** Relay `onTick` handler. Steps are written in call order. */
  readonly publish = (step: SinvalTick): Promise<void> => this.enqueue(() => this.write(step));

  /** Write any merged empty tick now. */
  flush(): Promise<void> {
    return this.enqueue(() => this.flushEmpty());
  }

  /** Flush, then stop the background timer. */
  async close(): Promise<void> {
    await this.flush();
    this.closed = true;
    if (this.flushTimer !== null) {
      clearTimeout(this.flushTimer);
      this.flushTimer = null;
    }
  }

  private enqueue(fn: () => Promise<void>): Promise<void> {
    const run = this.queue.then(fn);
    this.queue = run.catch(() => undefined);
    return run;
  }

  private async write(step: SinvalTick): Promise<void> {
    const pos = this.position;
    const index =
      pos !== null &&
      snapshotsEqual(pos.prev, step.prevSnapshot) &&
      snapshotsEqual(pos.cur, step.curSnapshot)
        ? pos.next
        : 0;

    const empty = step.kind === 'page' && step.final && step.rows.length === 0 && index === 0;
    if (empty && this.emptyTickFlushMs > 0) {
      const pending = this.pendingEmpty;
      if (pending !== null && snapshotsEqual(pending.cur, step.prevSnapshot)) {
        // (a, b] and (b, c] hold no rows, so neither does (a, c].
        this.pendingEmpty = { prev: pending.prev, cur: step.curSnapshot };
      } else {
        await this.flushEmpty();
        this.pendingEmpty = { prev: step.prevSnapshot, cur: step.curSnapshot };
      }
      this.position = null;
      this.armTimer();
      return;
    }

    await this.flushEmpty();
    await this.xadd(step, index);
    this.position = { prev: step.prevSnapshot, cur: step.curSnapshot, next: index + 1 };
  }

  private async flushEmpty(): Promise<void> {
    const pending = this.pendingEmpty;
    if (pending === null) {
      return;
    }
    await this.xadd(
      { kind: 'page', prevSnapshot: pending.prev, curSnapshot: pending.cur, rows: [], final: true },
      0,
    );
    // Only clear after the write succeeded; a failed flush is retried with the next step.
    if (this.pendingEmpty === pending) {
      this.pendingEmpty = null;
    }
  }

  private async xadd(step: SinvalTick, index: number): Promise<void> {
    await this.redis.call(
      'XADD',
      this.streamKey,
      'MAXLEN',
      '~',
      this.maxLen,
      '*',
      ...encodeStreamStep(step, index),
    );
    this.entriesWritten += 1;
  }

  private armTimer(): void {
    if (this.flushTimer !== null || this.closed) {
      return;
    }
    this.flushTimer = setTimeout(() => {
      this.flushTimer = null;
      this.flush().catch((err: unknown) => {
        this.onError?.(err);
        if (this.pendingEmpty !== null) {
          this.armTimer();
        }
      });
    }, this.emptyTickFlushMs);
    this.flushTimer.unref();
  }
}
