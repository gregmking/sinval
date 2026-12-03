import type { SinvalSourceListeners, SinvalTiming } from '@sinvaljs/client';

/** A deterministic clock: timers run in time order when the test advances it. */
export class Clock {
  time = 0;
  private timers: { at: number; seq: number; fn: () => void }[] = [];
  private seq = 0;
  timing(random: () => number): SinvalTiming {
    return {
      now: () => this.time,
      random,
      setTimeout: (fn, ms) => {
        const t = { at: this.time + ms, seq: ++this.seq, fn };
        this.timers.push(t);
        return t;
      },
      clearTimeout: (h) => {
        this.timers = this.timers.filter((t) => t !== h);
      },
    };
  }
  async runUntil(end: number): Promise<void> {
    for (;;) {
      this.timers.sort((a, b) => a.at - b.at || a.seq - b.seq);
      const next = this.timers[0];
      if (next === undefined || next.at > end) break;
      this.timers.shift();
      this.time = next.at;
      next.fn();
      await Promise.resolve();
    }
    this.time = end;
    await new Promise((r) => setImmediate(r));
  }
}

/** One hint stream shared by every viewer, in one scope. */
export class Broadcast {
  constructor(readonly scopeKey: string) {}
  private readonly hintListeners = new Set<SinvalSourceListeners['hint']>();
  on<K extends keyof SinvalSourceListeners>(event: K, listener: SinvalSourceListeners[K]) {
    if (event === 'hint') this.hintListeners.add(listener as SinvalSourceListeners['hint']);
    return () => undefined;
  }
  hint(entityId: string) {
    for (const l of this.hintListeners)
      l({ scopeKey: this.scopeKey, eventType: 'row.changed', entityId });
  }
}
