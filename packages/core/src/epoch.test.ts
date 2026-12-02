import { describe, expect, it } from 'vitest';
import {
  MAX_EPOCH_BYTES,
  MAX_EPOCH_XIP_EXTENSION,
  canonicalSnapshot,
  compareSnapshots,
  decodeEpoch,
  encodeEpoch,
  withVisibleTxid,
} from './epoch.js';
import { SinvalCursorError, isVisibleInSnapshot, type PgSnapshot } from './snapshot.js';

const U = 12n; // Universe of txids 1..U-1 for brute-force checks.

function visibleSet(s: PgSnapshot): Set<bigint> {
  const out = new Set<bigint>();
  for (let t = 1n; t < U + 4n; t++) {
    if (isVisibleInSnapshot(t, s)) out.add(t);
  }
  return out;
}

/** Every snapshot over a small universe, in PostgreSQL's (possibly non-canonical) form. */
function* allSnapshots(): Generator<PgSnapshot> {
  for (let xmax = 1n; xmax <= 7n; xmax++) {
    const between: bigint[] = [];
    for (let x = 1n; x < xmax; x++) between.push(x);
    for (let mask = 0; mask < 1 << between.length; mask++) {
      const xip = between.filter((_, i) => (mask & (1 << i)) !== 0);
      const lowest = xip[0] ?? xmax;
      for (let xmin = 1n; xmin <= lowest; xmin++) {
        // Any xmin up to the lowest in-progress id is a valid encoding of a visible set.
        yield { xmin, xmax, xip };
      }
    }
  }
}

const subset = (a: Set<bigint>, b: Set<bigint>) => [...a].every((x) => b.has(x));

describe('epochs: canonical form, own-txid visibility, and the snapshot partial order', () => {
  it('canonicalSnapshot preserves the visible set', () => {
    for (const s of allSnapshots()) {
      expect(visibleSet(canonicalSnapshot(s))).toEqual(visibleSet(s));
    }
  });

  it('withVisibleTxid sees exactly what the snapshot saw plus the txid', () => {
    for (const s of allSnapshots()) {
      for (let t = 1n; t < 10n; t++) {
        const e = withVisibleTxid(s, t)!;
        const expected = visibleSet(s);
        expected.add(t);
        expect(visibleSet(e)).toEqual(expected);
        expect(e).toEqual(canonicalSnapshot(e));
      }
    }
  });

  it("models a writer's own snapshot as PostgreSQL reports it (xmax equal to its own txid)", () => {
    // Observed on PostgreSQL 17: a transaction with txid 740 sees `740:740:`.
    const own = withVisibleTxid({ xmin: 740n, xmax: 740n, xip: [] }, 740n)!;
    expect(own).toEqual({ xmin: 741n, xmax: 741n, xip: [] });
    // With other writers in between, they stay invisible.
    expect(withVisibleTxid({ xmin: 738n, xmax: 739n, xip: [738n] }, 742n)).toEqual({
      xmin: 738n,
      xmax: 743n,
      xip: [738n, 739n, 740n, 741n],
    });
  });

  it('refuses to build an epoch that would list too many in-progress ids', () => {
    const s = { xmin: 10n, xmax: 10n, xip: [] };
    expect(withVisibleTxid(s, 10n + BigInt(MAX_EPOCH_XIP_EXTENSION))).not.toBeNull();
    expect(withVisibleTxid(s, 11n + BigInt(MAX_EPOCH_XIP_EXTENSION))).toBeNull();
  });

  it('compareSnapshots agrees with brute-force visible-set inclusion, for every pair', () => {
    const snaps = [...allSnapshots()].filter((_, i) => i % 3 === 0);
    let concurrent = 0;
    for (const a of snaps) {
      const va = visibleSet(a);
      for (const b of snaps) {
        const vb = visibleSet(b);
        const expected =
          subset(va, vb) && subset(vb, va)
            ? 'equal'
            : subset(va, vb)
              ? 'older'
              : subset(vb, va)
                ? 'newer'
                : 'concurrent';
        if (expected === 'concurrent') concurrent++;
        expect(compareSnapshots(a, b)).toBe(expected);
      }
    }
    expect(concurrent).toBeGreaterThan(0);
  });

  it('round-trips the header encoding and rejects anything else', () => {
    const s = { xmin: 5n, xmax: 9n, xip: [5n, 7n] };
    expect(encodeEpoch(s)).toBe('e1:5:9:5,7');
    expect(decodeEpoch('e1:5:9:5,7')).toEqual(s);
    expect(() => decodeEpoch('v1:5:9:5,7')).toThrow(SinvalCursorError);
    expect(() => decodeEpoch('e1:9:5:')).toThrow(SinvalCursorError);
    expect(() => decodeEpoch(`e1:${'1'.repeat(MAX_EPOCH_BYTES)}`)).toThrow(SinvalCursorError);
    const huge = {
      xmin: 1n,
      xmax: 100_000n,
      xip: Array.from({ length: 500 }, (_, i) => BigInt(i + 1) * 100n),
    };
    expect(encodeEpoch(huge)).toBeNull();
  });
});
