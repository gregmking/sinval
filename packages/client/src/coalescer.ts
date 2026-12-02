import { defaultTiming, type SinvalTiming } from './timing.js';

export interface CoalescerOptions<T> {
  /** Collect items for this long after the first one arrives. Default 150 ms. */
  readonly windowMs?: number;
  /**
   * Add a random delay in `[0, jitterMs)` to each flush, drawn independently per client, so many
   * viewers invalidated by one write do not all refetch at the same instant. Default 300 ms.
   */
  readonly jitterMs?: number;
  /** Deduplication key for queued items. */
  readonly key: (item: T) => string;
  readonly flush: (items: T[]) => void;
  readonly timing?: SinvalTiming;
}

/**
 * Collapses a burst of invalidations into one flush per window. The first item starts a timer for
 * `windowMs + jitter`; everything that arrives before it fires is flushed together, deduplicated.
 * A burst lasting `D` ms therefore causes at most `ceil(D / windowMs) + 1` flushes, and each
 * flush happens at most `windowMs + jitterMs` after the oldest item it contains.
 */
export class InvalidationCoalescer<T> {
  private readonly windowMs: number;
  private readonly jitterMs: number;
  private readonly timing: SinvalTiming;
  private pending = new Map<string, T>();
  private timer: unknown = null;
  private disposed = false;

  constructor(private readonly options: CoalescerOptions<T>) {
    this.windowMs = options.windowMs ?? 150;
    this.jitterMs = options.jitterMs ?? 300;
    this.timing = options.timing ?? defaultTiming;
  }

  get size(): number {
    return this.pending.size;
  }

  add(item: T): void {
    if (this.disposed) {
      return;
    }
    this.pending.set(this.options.key(item), item);
    if (this.timer === null) {
      const delay = this.windowMs + Math.floor(this.timing.random() * this.jitterMs);
      this.timer = this.timing.setTimeout(() => {
        this.flushNow();
      }, delay);
    }
  }

  /** Flush immediately (for example before the page unloads, or in tests). */
  flushNow(): void {
    if (this.timer !== null) {
      this.timing.clearTimeout(this.timer);
      this.timer = null;
    }
    if (this.pending.size === 0) {
      return;
    }
    const items = [...this.pending.values()];
    this.pending = new Map();
    this.options.flush(items);
  }

  dispose(): void {
    this.disposed = true;
    if (this.timer !== null) {
      this.timing.clearTimeout(this.timer);
      this.timer = null;
    }
    this.pending.clear();
  }
}
