/** Timer and randomness sources, injectable so tests can run on a virtual clock. */
export interface SinvalTiming {
  readonly now: () => number;
  readonly random: () => number;
  readonly setTimeout: (fn: () => void, ms: number) => unknown;
  readonly clearTimeout: (handle: unknown) => void;
}

export const defaultTiming: SinvalTiming = {
  now: () => Date.now(),
  random: () => Math.random(),
  setTimeout: (fn, ms) => setTimeout(fn, ms),
  clearTimeout: (handle) => {
    clearTimeout(handle as ReturnType<typeof setTimeout>);
  },
};

/**
 * Reconnect delays with "decorrelated jitter": each delay is drawn uniformly from
 * `[base, previous * 3]`, capped. Clients that failed together drift apart instead of retrying in
 * lockstep, and a run of failures still backs off roughly exponentially.
 */
export class DecorrelatedJitterBackoff {
  private previous: number;

  constructor(
    private baseMs: number,
    private readonly capMs: number,
    private readonly random: () => number,
  ) {
    this.previous = baseMs;
  }

  next(): number {
    const upper = Math.max(this.baseMs, this.previous * 3);
    const delay = Math.min(this.capMs, this.baseMs + this.random() * (upper - this.baseMs));
    this.previous = delay;
    return Math.round(delay);
  }

  reset(): void {
    this.previous = this.baseMs;
  }

  /** The server's `retry:` hint replaces the base delay. */
  setBase(ms: number): void {
    this.baseMs = Math.min(ms, this.capMs);
    this.previous = Math.max(this.previous, this.baseMs);
  }
}
