import { describe, expect, it } from 'vitest';
import { SinvalQueryBridge, sinvalMeta } from '@sinvaljs/tanstack-query';
import { QueryClient, QueryObserver } from '@tanstack/query-core';
import { Broadcast, Clock } from './fixtures/virtual-clock.js';
import { seededRandom } from './reference-subscriber.js';

/**
 * Invariant I-6 (b): a write burst seen by many viewers collapses into a bounded number of
 * refetches per viewer, spread across the jitter window instead of arriving as one spike.
 * Deterministic: one virtual clock, a seeded random source per viewer, real QueryClients.
 */

const VIEWERS = 100;
const ROWS = 500;
const BURST_MS = 1000;
const WINDOW_MS = 150;
const JITTER_MS = 300;
const SCOPE = 'workspace:workspaceId=w';

async function simulate(jitterMs: number, windowMs: number) {
  const clock = new Clock();
  const broadcast = new Broadcast(SCOPE);
  const fetches: { viewer: number; query: string; at: number }[] = [];
  const viewers = Array.from({ length: VIEWERS }, (_, v) => {
    const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false } } });
    const bridge = new SinvalQueryBridge(queryClient, {
      source: broadcast,
      coalesceMs: windowMs,
      jitterMs,
      timing: clock.timing(seededRandom(1000 + v)),
    });
    for (const query of ['list', 'count', 'activity']) {
      new QueryObserver(queryClient, {
        queryKey: [query],
        meta: sinvalMeta({ scopes: [SCOPE] }),
        queryFn: () => {
          fetches.push({ viewer: v, query, at: clock.time });
          return Promise.resolve(clock.time);
        },
      }).subscribe(() => undefined);
    }
    return { queryClient, bridge };
  });
  await new Promise((r) => setImmediate(r));
  fetches.length = 0; // Ignore the initial loads.

  const rand = seededRandom(7);
  const times = Array.from({ length: ROWS }, () => Math.floor(rand() * BURST_MS)).sort(
    (a, b) => a - b,
  );
  for (const [i, at] of times.entries()) {
    await clock.runUntil(at);
    broadcast.hint(`row-${i}`);
  }
  await clock.runUntil(BURST_MS + windowMs + jitterMs + 1);
  for (const v of viewers) v.bridge.dispose();
  return fetches;
}

function peakPerBucket(fetches: { at: number }[], bucketMs: number): number {
  const buckets = new Map<number, number>();
  for (const f of fetches) {
    const b = Math.floor(f.at / bucketMs);
    buckets.set(b, (buckets.get(b) ?? 0) + 1);
  }
  return Math.max(...buckets.values());
}

describe('Invariant I-6 (b): bounded, spread refetch amplification', () => {
  it(`${ROWS} rows over ${BURST_MS} ms across ${VIEWERS} viewers`, async () => {
    const fetches = await simulate(JITTER_MS, WINDOW_MS);

    // Bounded: each viewer refetches each query at most once per coalescing window, so a burst of
    // D ms costs at most ceil(D / window) + 1 refetches per query, instead of one per row.
    const perViewerQuery = new Map<string, number>();
    for (const f of fetches) {
      const k = `${f.viewer}/${f.query}`;
      perViewerQuery.set(k, (perViewerQuery.get(k) ?? 0) + 1);
    }
    const bound = Math.ceil(BURST_MS / WINDOW_MS) + 1;
    expect(perViewerQuery.size).toBe(VIEWERS * 3);
    expect(Math.max(...perViewerQuery.values())).toBeLessThanOrEqual(bound);
    expect(fetches.length).toBeLessThanOrEqual(VIEWERS * 3 * bound);
    // vs. no coalescing: VIEWERS * 3 * ROWS = 150,000 refetches.
    expect(fetches.length).toBeLessThan((VIEWERS * 3 * ROWS) / 50);

    // Every row is eventually reflected: each viewer's last refetch happens after the last row.
    const lastRow = Math.max(...fetches.map((f) => f.at)) - WINDOW_MS - JITTER_MS;
    for (let v = 0; v < VIEWERS; v++) {
      const last = Math.max(...fetches.filter((f) => f.viewer === v).map((f) => f.at));
      expect(last).toBeGreaterThanOrEqual(lastRow);
    }

    // Spread: without jitter every viewer refetches in the same instant; with jitter the busiest
    // 10 ms bucket holds a small fraction of that.
    const synchronized = await simulate(0, WINDOW_MS);
    const peakWithout = peakPerBucket(synchronized, 10);
    const peakWith = peakPerBucket(fetches, 10);
    expect(peakWithout).toBe(VIEWERS * 3);
    expect(peakWith).toBeLessThanOrEqual(peakWithout / 4);
  });
});
