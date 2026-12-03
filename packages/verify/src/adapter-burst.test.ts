import { describe, expect, it } from 'vitest';
import { connectSinval, sinvalTag, SINVAL_TAG_TYPE } from '@sinvaljs/rtk-query';
import { SinvalSWRBridge } from '@sinvaljs/swr';
import { configureStore } from '@reduxjs/toolkit';
import { createApi } from '@reduxjs/toolkit/query';
import { unstable_serialize } from 'swr';
import { Broadcast, Clock } from './fixtures/virtual-clock.js';
import { seededRandom } from './reference-subscriber.js';

/**
 * Invariant I-6 (b) through the RTK Query and SWR adapters: a write burst seen by many viewers
 * costs each viewer a bounded number of refetches per cached entry, not one per row. Each adapter
 * is checked against a negative control that translates every hint as it arrives, which must
 * blow through the bound, so the check can tell coalescing from its absence.
 */

const VIEWERS = 100;
const ROWS = 500;
const BURST_MS = 1000;
const WINDOW_MS = 150;
const JITTER_MS = 300;
const SCOPE = 'workspace:workspaceId=w';
const ENTRIES = ['list', 'count', 'activity'] as const;
const BOUND = Math.ceil(BURST_MS / WINDOW_MS) + 1;

interface Fetch {
  readonly viewer: number;
  readonly entry: string;
  readonly at: number;
}

interface Viewer {
  dispose(): void;
}

/** Drive a burst of ROWS hints across VIEWERS viewers built by `makeViewer`. */
async function burst(
  makeViewer: (
    v: number,
    clock: Clock,
    broadcast: Broadcast,
    record: (entry: string) => void,
  ) => Viewer,
  viewerCount = VIEWERS,
): Promise<{ fetches: Fetch[]; lastHint: number }> {
  const clock = new Clock();
  const broadcast = new Broadcast(SCOPE);
  const fetches: Fetch[] = [];
  const viewers = Array.from({ length: viewerCount }, (_, v) =>
    makeViewer(v, clock, broadcast, (entry) => fetches.push({ viewer: v, entry, at: clock.time })),
  );
  for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r));
  fetches.length = 0; // Ignore the initial loads.

  const rand = seededRandom(7);
  const times = Array.from({ length: ROWS }, () => Math.floor(rand() * BURST_MS)).sort(
    (a, b) => a - b,
  );
  for (const [i, at] of times.entries()) {
    await clock.runUntil(at);
    broadcast.hint(`row-${i}`);
  }
  await clock.runUntil(BURST_MS + WINDOW_MS + JITTER_MS + 1);
  for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r));
  for (const v of viewers) v.dispose();
  return { fetches, lastHint: times.at(-1)! };
}

function perEntry(fetches: readonly Fetch[]): Map<string, number> {
  const counts = new Map<string, number>();
  for (const f of fetches) {
    const k = `${f.viewer}/${f.entry}`;
    counts.set(k, (counts.get(k) ?? 0) + 1);
  }
  return counts;
}

function expectBounded({ fetches, lastHint }: { fetches: Fetch[]; lastHint: number }): void {
  const counts = perEntry(fetches);
  expect(counts.size).toBe(VIEWERS * ENTRIES.length); // every entry refetched at least once
  expect(Math.max(...counts.values())).toBeLessThanOrEqual(BOUND);
  // Every row is reflected: each viewer's last refetch comes after the last hint.
  for (let v = 0; v < VIEWERS; v++) {
    const last = Math.max(...fetches.filter((f) => f.viewer === v).map((f) => f.at));
    expect(last).toBeGreaterThanOrEqual(lastHint);
  }
}

function expectUnbounded({ fetches }: { fetches: Fetch[] }): void {
  expect(Math.max(...perEntry(fetches).values())).toBeGreaterThan(BOUND * 10);
}

// ---------------------------------------------------------------------------------------------
// RTK Query: one store per viewer, three endpoints providing the scope's tag.

function rtkViewer(coalesced: boolean) {
  return (v: number, clock: Clock, broadcast: Broadcast, record: (entry: string) => void) => {
    const api = createApi({
      reducerPath: 'api',
      tagTypes: [SINVAL_TAG_TYPE],
      baseQuery: (entry: string) => {
        record(entry);
        return { data: clock.time };
      },
      endpoints: (build) => ({
        entry: build.query<number, string>({
          query: (entry) => entry,
          providesTags: [sinvalTag(SCOPE)],
        }),
      }),
    });
    const store = configureStore({
      reducer: { [api.reducerPath]: api.reducer },
      middleware: (gdm) => gdm().concat(api.middleware),
    });
    const subs = ENTRIES.map((entry) => store.dispatch(api.endpoints.entry.initiate(entry)));
    let dispose: () => void;
    if (coalesced) {
      const connection = connectSinval({
        api,
        dispatch: store.dispatch,
        source: broadcast,
        coalesceMs: WINDOW_MS,
        jitterMs: JITTER_MS,
        timing: clock.timing(seededRandom(1000 + v)),
      });
      dispose = () => {
        connection.dispose();
      };
    } else {
      // Negative control: one invalidateTags per hint.
      dispose = broadcast.on('hint', (hint) => {
        store.dispatch(api.util.invalidateTags([sinvalTag(hint.scopeKey)]));
      });
    }
    return {
      dispose: () => {
        dispose();
        for (const s of subs) s.unsubscribe();
      },
    };
  };
}

// ---------------------------------------------------------------------------------------------
// SWR: one bridge per viewer, three keys; `mutate(key)` is a revalidation, i.e. one fetch.

function swrViewer(coalesced: boolean) {
  return (v: number, clock: Clock, broadcast: Broadcast, record: (entry: string) => void) => {
    const keys = ENTRIES.map((entry) => ['viewer', v, entry] as const);
    const mutate = (key: unknown) => {
      record((key as readonly [string, number, string])[2]);
    };
    if (!coalesced) {
      // Negative control: revalidate every matching key per hint.
      const off = broadcast.on('hint', (hint) => {
        if (hint.scopeKey === SCOPE) for (const key of keys) mutate(key);
      });
      return { dispose: off };
    }
    const bridge = new SinvalSWRBridge({
      source: broadcast,
      coalesceMs: WINDOW_MS,
      jitterMs: JITTER_MS,
      timing: clock.timing(seededRandom(1000 + v)),
    });
    bridge.attach({ cache: new Map<string, { data?: unknown }>(), mutate });
    for (const key of keys) {
      bridge.register(key, { scopes: [SCOPE] });
      expect(unstable_serialize(key)).toContain(String(v));
    }
    return {
      dispose: () => {
        bridge.dispose();
      },
    };
  };
}

describe('Invariant I-6 (b) through the cache adapters', () => {
  it(`RTK Query: ${ROWS} rows over ${BURST_MS} ms, ${VIEWERS} viewers, at most ${BOUND} refetches per endpoint`, async () => {
    expectBounded(await burst(rtkViewer(true)));
  });

  it('RTK Query negative control: invalidating per hint exceeds the bound', async () => {
    // A few viewers are enough to show the per-entry count; each costs ROWS refetches.
    expectUnbounded(await burst(rtkViewer(false), 10));
  });

  it(`SWR: ${ROWS} rows over ${BURST_MS} ms, ${VIEWERS} viewers, at most ${BOUND} revalidations per key`, async () => {
    expectBounded(await burst(swrViewer(true)));
  });

  it('SWR negative control: revalidating per hint exceeds the bound', async () => {
    expectUnbounded(await burst(swrViewer(false), 10));
  });
});
