import {
  decodeCursor,
  encodeCursor,
  hintFramesForPage,
  isSnapshotLeq,
  isVisibleInSnapshot,
  type PgSnapshot,
  type SinvalOutboxRow,
  type SinvalSseFrame,
} from '@sinvaljs/core';
import { streamReplayFromCursor, type QueryExecutor, type SinvalTick } from '@sinvaljs/pg';

/**
 * Reference model of one SSE subscriber behind a hub, used by the verification suite.
 *
 * It applies the protocol rules the real hub (Milestone 2) must follow:
 * - live ticks are converted to frames with `hintFramesForPage` (per-frame cursor rule);
 * - rows already visible in the subscriber's own cursor are filtered out, and ticks the cursor
 *   already covers are skipped (protects the replay/live boundary);
 * - reconnects replay from the last received frame id with `streamReplayFromCursor`, buffering
 *   live ticks until the replay completes.
 *
 * `chaos` decides, per delivered frame, whether the connection drops right after it.
 */
export class ReferenceSubscriber {
  /** Last SSE `id` the client received (what a browser would send as `Last-Event-ID`). */
  cursor: string;
  connected = true;
  readonly deliveredCounts = new Map<string, number>();
  resyncCount = 0;
  disconnects = 0;
  private replaying = false;
  private buffered: SinvalTick[] = [];

  constructor(
    initial: PgSnapshot,
    private readonly chaos: () => boolean = () => false,
  ) {
    this.cursor = encodeCursor(initial);
  }

  get duplicateCount(): number {
    let dups = 0;
    for (const count of this.deliveredCounts.values()) {
      dups += count - 1;
    }
    return dups;
  }

  /** Feed one relay tick (as a hub would after fan-out). */
  onTick(tick: SinvalTick): void {
    if (!this.connected) {
      return;
    }
    if (this.replaying) {
      this.buffered.push(tick);
      return;
    }
    this.applyTick(tick);
  }

  /** Reconnect with `Last-Event-ID: cursor`, replay what was missed, then rejoin the live stream. */
  async reconnect(executor: QueryExecutor, schema: string): Promise<void> {
    if (this.connected) {
      return;
    }
    this.connected = true;
    this.replaying = true;
    this.buffered = [];
    try {
      const from = decodeCursor(this.cursor);
      const startCursor = this.cursor;
      for await (const step of streamReplayFromCursor(executor, from, { schema, pageSize: 7 })) {
        if (step.kind === 'page') {
          this.applyFrames(
            hintFramesForPage(
              step.rows.map(toHint),
              { prev: startCursor, cur: encodeCursor(step.snapshot) },
              false,
            ),
            false,
          );
        } else if (step.kind === 'complete') {
          this.applyFrames(
            hintFramesForPage([], { prev: startCursor, cur: encodeCursor(step.snapshot) }, true),
            false,
          );
        } else {
          this.resyncCount += 1;
          this.cursor = encodeCursor(step.snapshot);
        }
      }
    } finally {
      this.replaying = false;
    }
    const pending = this.buffered;
    this.buffered = [];
    for (const tick of pending) {
      if (!this.applyTick(tick)) {
        break; // Chaos dropped the connection; the next reconnect replays the rest.
      }
    }
  }

  /** Apply one live tick; returns whether the subscriber is still connected afterwards. */
  private applyTick(tick: SinvalTick): boolean {
    if (tick.kind === 'control') {
      return true; // This model has no authorization; revocation is covered by the hub tests.
    }
    const mine = cursorSnapshot(this.cursor);
    if (tick.kind === 'resync_required') {
      if (mine === null || !isSnapshotLeq(tick.curSnapshot, mine)) {
        this.resyncCount += 1;
        this.cursor = encodeCursor(tick.curSnapshot);
      }
      return true;
    }
    if (mine !== null && isSnapshotLeq(tick.curSnapshot, mine)) {
      return true; // Already covered by a replay that ran past this tick.
    }
    const rows =
      mine === null ? tick.rows : tick.rows.filter((row) => !isVisibleInSnapshot(row.txid, mine));
    const frames = hintFramesForPage(
      rows.map(toHint),
      { prev: this.cursor, cur: encodeCursor(tick.curSnapshot) },
      tick.final,
    );
    return this.applyFrames(frames, true);
  }

  private applyFrames(frames: readonly SinvalSseFrame[], allowChaos: boolean): boolean {
    for (const frame of frames) {
      if (frame.kind === 'hint' && frame.hint.entityId !== null) {
        const id = frame.hint.entityId;
        this.deliveredCounts.set(id, (this.deliveredCounts.get(id) ?? 0) + 1);
      }
      if (frame.id !== undefined) {
        this.cursor = frame.id;
      }
      if (allowChaos && this.chaos()) {
        this.connected = false;
        this.disconnects += 1;
        return false;
      }
    }
    return true;
  }
}

function toHint(row: SinvalOutboxRow): {
  scopeKey: string;
  eventType: string;
  entityId: string | null;
} {
  return { scopeKey: row.scopeKey, eventType: row.eventType, entityId: row.entityId };
}

function cursorSnapshot(cursor: string): PgSnapshot | null {
  const decoded = decodeCursor(cursor);
  return decoded.kind === 'v1' ? decoded.snapshot : null;
}

/** Small deterministic PRNG (mulberry32) so failing chaos runs can be replayed from their seed. */
export function seededRandom(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let t = state;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
