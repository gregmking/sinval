import fc from 'fast-check';
import { describe, expect, it } from 'vitest';
import {
  SINVAL_REVOKE_EVENT,
  isSnapshotLeq,
  parsePgSnapshot,
  type PgSnapshot,
  type SinvalOutboxRow,
} from '@sinvaljs/core';
import type { SinvalTick } from '@sinvaljs/pg';
import { decodeStreamStep, encodeStreamStep } from './codec.js';
import { SinvalRedisPublisher } from './publisher.js';
import { parseXread, type SinvalRedisBlockingClient } from './redis.js';
import { SinvalRedisSubscriber, type SinvalSubscriberEvent } from './subscriber.js';

const snap = (n: number): PgSnapshot => parsePgSnapshot(`${n}:${n}:`);
const tick = (_n: number) => new Promise((r) => setImmediate(r));
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/**
 * In-memory Redis stream with exact MAXLEN trimming. In gated mode an `XREAD` waits until the test
 * releases it, so the order of reads and writes is fully decided by the test.
 */
class FakeStream implements SinvalRedisBlockingClient {
  entries: { n: number; fields: string[] }[] = [];
  /** Every entry ever added, trimmed or not. */
  readonly history: string[][] = [];
  next = 1;
  corruptNext = false;
  failReads = 0;
  waiting: {
    from: number;
    count: number;
    resolve: (v: unknown) => void;
    reject: (e: unknown) => void;
  } | null = null;
  constructor(private readonly gated: boolean) {}

  get tail(): number {
    return this.next - 1;
  }

  call(command: string, ...args: (string | number)[]): Promise<unknown> {
    switch (command) {
      case 'XADD': {
        const star = args.indexOf('*');
        const maxLen = Number(args[3]);
        let fields = args.slice(star + 1).map(String);
        if (this.corruptNext) {
          this.corruptNext = false;
          fields = ['v', '1', 'k', 'p', 'p', 'not-a-snapshot'];
        }
        const n = this.next++;
        this.entries.push({ n, fields });
        this.history.push(fields);
        if (this.entries.length > maxLen) this.entries.splice(0, this.entries.length - maxLen);
        if (!this.gated) this.release();
        return Promise.resolve(`${n}-0`);
      }
      case 'XREVRANGE': {
        const last = this.entries.at(-1);
        return Promise.resolve(last ? [[`${last.n}-0`, last.fields]] : []);
      }
      case 'XREAD': {
        const from = Number(String(args.at(-1)).split('-')[0]);
        const count = Number(args[1]);
        return new Promise((resolve, reject) => {
          this.waiting = { from, count, resolve, reject };
          if (!this.gated && this.entries.some((e) => e.n > from)) this.release();
        });
      }
      default:
        return Promise.reject(new Error(`unsupported ${command}`));
    }
  }

  /** Answer the pending XREAD (or fail it). */
  release(): void {
    const w = this.waiting;
    if (w === null) return;
    this.waiting = null;
    if (this.failReads > 0) {
      this.failReads -= 1;
      w.reject(new Error('injected redis failure'));
      return;
    }
    const out = this.entries.filter((e) => e.n > w.from).slice(0, w.count);
    w.resolve(out.length === 0 ? null : [['k', out.map((e) => [`${e.n}-0`, e.fields])]]);
  }

  disconnect(): void {
    this.waiting?.reject(new Error('disconnected'));
    this.waiting = null;
  }

  trimTo(keep: number): void {
    if (this.entries.length > keep) this.entries.splice(0, this.entries.length - keep);
  }

  /** Let the subscriber read until it has asked for entries past the tail. */
  async settle(): Promise<void> {
    for (let i = 0; i < 10_000; i++) {
      for (let j = 0; j < 500 && this.waiting === null; j++) await (j < 50 ? tick(0) : sleep(1));
      if (this.waiting === null) throw new Error('subscriber stopped reading');
      if (this.waiting.from >= this.tail && this.failReads === 0) return;
      this.release();
    }
    throw new Error('subscriber did not settle');
  }
}

/** An in-memory outbox: txid t is visible in snapshot n:n: iff t < n. */
class Outbox {
  rows: SinvalOutboxRow[] = [];
  nextTxid = 100;
  write(n: number): void {
    for (let i = 0; i < n; i++) {
      const txid = this.nextTxid++;
      const control = txid % 7 === 0;
      this.rows.push({
        txid: BigInt(txid),
        seq: 1n,
        tenantId: 't',
        scopeKey: control ? '*' : 'ws',
        eventType: control ? SINVAL_REVOKE_EVENT : 'item.changed',
        entityId: `e${txid}`,
      });
    }
  }
  now(): PgSnapshot {
    return snap(this.nextTxid);
  }
  /** The relay's tick, as `streamTick` produces it, in pages of 3. */
  *readTick(prev: PgSnapshot, cur: PgSnapshot): Generator<SinvalTick> {
    const inRange = this.rows.filter((r) => r.txid >= prev.xmax && r.txid < cur.xmax);
    const control = inRange.filter((r) => r.eventType === SINVAL_REVOKE_EVENT);
    const hints = inRange.filter((r) => r.eventType !== SINVAL_REVOKE_EVENT);
    for (let i = 0; i < control.length; i += 3) {
      yield {
        kind: 'control',
        prevSnapshot: prev,
        curSnapshot: cur,
        rows: control.slice(i, i + 3),
      };
    }
    const pages = [];
    for (let i = 0; i < hints.length; i += 3) pages.push(hints.slice(i, i + 3));
    if (pages.length === 0) pages.push([]);
    for (const [i, rows] of pages.entries()) {
      yield {
        kind: 'page',
        prevSnapshot: prev,
        curSnapshot: cur,
        rows,
        final: i === pages.length - 1,
      };
    }
  }
}

/** Records the feed and checks it the way the hub relies on it. */
class FeedChecker {
  covered: PgSnapshot;
  readonly seen = new Set<bigint>();
  readonly violations: string[] = [];
  constructor(start: PgSnapshot) {
    this.covered = start;
  }
  onTick = (t: SinvalTick): void => {
    if (t.kind === 'page' && !isSnapshotLeq(t.prevSnapshot, this.covered)) {
      this.violations.push(`gap: tick from ${t.prevSnapshot.xmax} past ${this.covered.xmax}`);
    }
    if (t.kind !== 'resync_required') for (const r of t.rows) this.seen.add(r.txid);
    const done = t.kind === 'resync_required' || (t.kind === 'page' && t.final);
    if (done && !isSnapshotLeq(t.curSnapshot, this.covered)) this.covered = t.curSnapshot;
  };
}

function setup(
  outbox: Outbox,
  gated: boolean,
  options: {
    emptyTickFlushMs?: number;
    idleCheckMs?: number | null;
    readTick?: (prev: PgSnapshot, cur: PgSnapshot) => AsyncIterable<SinvalTick>;
  } = {},
) {
  const redis = new FakeStream(gated);
  const publisher = new SinvalRedisPublisher({
    redis,
    maxLen: 1000,
    emptyTickFlushMs: options.emptyTickFlushMs ?? 0,
  });
  const events: SinvalSubscriberEvent[] = [];
  const start = outbox.now();
  const checker = new FeedChecker(start);
  const subscriber = new SinvalRedisSubscriber({
    redis,
    executor: { query: () => Promise.reject(new Error('no database in unit tests')) },
    onTick: checker.onTick,
    blockMs: 5,
    retryMinMs: 1,
    retryMaxMs: 2,
    onEvent: (e) => events.push(e),
    currentSnapshot: () => Promise.resolve(outbox.now()),
    ...(options.idleCheckMs !== undefined ? { idleCheckMs: options.idleCheckMs } : {}),
    readTick:
      options.readTick ??
      async function* (prev, cur) {
        yield* outbox.readTick(prev, cur);
      },
  });
  return { redis, publisher, subscriber, checker, events, start };
}

describe('stream codec', () => {
  it('round-trips every step kind and rejects anything malformed', () => {
    const rows: SinvalOutboxRow[] = [
      { txid: 101n, seq: 1n, tenantId: 't', scopeKey: 'ws', eventType: 'x', entityId: null },
      { txid: 105n, seq: 2n, tenantId: 't', scopeKey: 'ws', eventType: 'x', entityId: 'é"\n' },
    ];
    const prev = parsePgSnapshot('100:103:101');
    const cur = parsePgSnapshot('104:110:');
    const steps: SinvalTick[] = [
      { kind: 'control', prevSnapshot: prev, curSnapshot: cur, rows },
      { kind: 'page', prevSnapshot: prev, curSnapshot: cur, rows, final: false },
      { kind: 'page', prevSnapshot: prev, curSnapshot: cur, rows: [], final: true },
      { kind: 'resync_required', prevSnapshot: prev, curSnapshot: cur, minRetainedTxid: 90n },
    ];
    for (const [i, step] of steps.entries()) {
      expect(decodeStreamStep(encodeStreamStep(step, i))).toEqual({ step, index: i });
    }
    const good = encodeStreamStep(steps[1]!, 3);
    const set = (key: string, value: string) => {
      const f = [...good];
      f[f.indexOf(key) + 1] = value;
      return f;
    };
    const bad: unknown[][] = [
      good.slice(1),
      set('v', '2'),
      set('k', 'z'),
      set('p', 'nope'),
      set('c', '1:1:'), // cur before prev
      set('i', '-1'),
      set('f', 'yes'),
      set('r', '{'),
      set('r', '[[1]]'),
      set('r', JSON.stringify([['102', '1', 't', 'ws', 'x', null]])), // visible in prev
      set('r', JSON.stringify([['200', '1', 't', 'ws', 'x', null]])), // not committed in cur
      set('r', JSON.stringify([['101', '1', 't', 'ws', 5, null]])),
      [1, 2],
    ];
    for (const fields of bad) expect(decodeStreamStep(fields)).toBeNull();
    expect(() => parseXread([['k']])).toThrow();
    expect(() => parseXread(['k', 'not-entries'])).toThrow();
    expect(() => parseXread({ a: [], b: [] })).toThrow();
    expect(() =>
      parseXread(
        new Map([
          ['a', []],
          ['b', []],
        ]),
      ),
    ).toThrow();
    expect(parseXread(null)).toEqual([]);
    expect(parseXread(undefined)).toEqual([]);
    expect(parseXread([])).toEqual([]);
    expect(parseXread({})).toEqual([]);
    expect(parseXread(new Map())).toEqual([]);

    const entry: [string, string[]] = ['1-0', ['v', '1']];
    const expected = [{ id: '1-0', fields: ['v', '1'] }];
    // RESP2: [[key, entries]]
    expect(parseXread([['sinval:ticks', [entry]]])).toEqual(expected);
    // RESP3 with ioredis replyMapping: 'legacy': [key, entries]
    expect(parseXread(['sinval:ticks', [entry]])).toEqual(expected);
    // RESP3 with ioredis replyMapping: 'resp3': { [key]: entries }
    expect(parseXread({ 'sinval:ticks': [entry] })).toEqual(expected);
    // RESP3 as a Map (node-redis): Map { key => entries }
    expect(parseXread(new Map([['sinval:ticks', [entry]]]))).toEqual(expected);
  });
});

describe('SinvalRedisPublisher', () => {
  it('numbers the steps of each tick and merges consecutive empty ticks', async () => {
    const outbox = new Outbox();
    const redis = new FakeStream(false);
    const publisher = new SinvalRedisPublisher({ redis, emptyTickFlushMs: 60_000 });
    const decoded = () => redis.entries.map((e) => decodeStreamStep(e.fields)!);

    // Three empty ticks: nothing written yet, then one merged entry (100, 103].
    for (const [a, b] of [
      [100, 101],
      [101, 102],
      [102, 103],
    ] as const) {
      for (const s of outbox.readTick(snap(a), snap(b))) await publisher.publish(s);
    }
    expect(redis.entries).toHaveLength(0);
    outbox.nextTxid = 103;
    outbox.write(8); // 103..110, with control rows at 105.
    for (const s of outbox.readTick(snap(103), snap(111))) await publisher.publish(s);
    const d = decoded();
    expect(d[0]).toMatchObject({ index: 0, step: { kind: 'page', final: true, rows: [] } });
    expect(d[0]!.step.prevSnapshot.xmax).toBe(100n);
    expect(d[0]!.step.curSnapshot.xmax).toBe(103n);
    expect(d.slice(1).map((x) => [x.index, x.step.kind])).toEqual([
      [0, 'control'],
      [1, 'page'],
      [2, 'page'],
      [3, 'page'],
    ]);
    // A retried tick (same prev, new cur) starts again at index 0.
    for (const s of outbox.readTick(snap(103), snap(112))) await publisher.publish(s);
    expect(decoded().at(-4)!.index).toBe(0);
    await publisher.close();
  });

  it('flushes merged empty ticks on a timer, and a failed write rejects and is retried', async () => {
    const outbox = new Outbox();
    const redis = new FakeStream(false);
    const errors: unknown[] = [];
    const publisher = new SinvalRedisPublisher({
      redis,
      emptyTickFlushMs: 10,
      onError: (e) => errors.push(e),
    });
    for (const s of outbox.readTick(snap(100), snap(101))) await publisher.publish(s);
    await new Promise((r) => setTimeout(r, 40));
    expect(redis.entries).toHaveLength(1);

    const realCall = redis.call.bind(redis);
    let fail = 1;
    redis.call = (cmd, ...args) =>
      cmd === 'XADD' && fail-- > 0 ? Promise.reject(new Error('down')) : realCall(cmd, ...args);
    outbox.nextTxid = 101;
    outbox.write(2);
    const steps = [...outbox.readTick(snap(101), snap(103))];
    await expect(publisher.publish(steps[0]!)).rejects.toThrow('down');
    // The queue is not poisoned: the relay's retry goes through.
    for (const s of steps) await publisher.publish(s);
    expect(publisher.published).toBe(2);
    expect(() => new SinvalRedisPublisher({ redis, maxLen: 0 })).toThrow();
    await publisher.close();
    expect(errors).toEqual([]);
  });
});

describe('SinvalRedisSubscriber', () => {
  it('passes complete ticks through and fills trimmed entries from the outbox', async () => {
    const outbox = new Outbox();
    const { redis, publisher, subscriber, checker, events } = setup(outbox, true);
    await subscriber.start();
    let prev = outbox.now();
    const relayTick = async () => {
      const cur = outbox.now();
      for (const s of outbox.readTick(prev, cur)) await publisher.publish(s);
      prev = cur;
    };
    outbox.write(4);
    await relayTick();
    await redis.settle();
    expect(subscriber.stats.fills).toBe(0);

    // The pod falls behind and the head of the next ticks is trimmed away.
    outbox.write(10);
    await relayTick();
    outbox.write(5);
    await relayTick();
    redis.trimTo(3);
    await redis.settle();
    expect(events.some((e) => e.type === 'filled' && e.reason === 'gap')).toBe(true);
    expect(checker.violations).toEqual([]);
    expect([...checker.seen].length).toBe(outbox.rows.length);
    expect(subscriber.lastSnapshot!.xmax).toBe(outbox.now().xmax);
    await subscriber.stop();
  });

  it('a malformed entry brings the feed up to date from the outbox', async () => {
    const outbox = new Outbox();
    const { redis, publisher, subscriber, checker, events } = setup(outbox, true);
    await subscriber.start();
    const start = outbox.now();
    outbox.write(3);
    redis.corruptNext = true;
    for (const s of outbox.readTick(start, outbox.now())) await publisher.publish(s);
    await redis.settle();
    expect(events.find((e) => e.type === 'filled')).toMatchObject({ reason: 'malformed' });
    expect(checker.seen.size).toBe(3);
    expect(checker.violations).toEqual([]);
    await subscriber.stop();
  });

  it('retries after Redis errors and after a failed fill, losing nothing', async () => {
    const outbox = new Outbox();
    let failFills = 1;
    const { redis, publisher, subscriber, checker, events } = setup(outbox, true, {
      // The first fill fails after passing on one page.
      readTick: async function* (prev, cur) {
        const steps = [...outbox.readTick(prev, cur)];
        yield steps[0]!;
        if (failFills-- > 0) throw new Error('database blip');
        yield* steps.slice(1);
      },
    });
    await subscriber.start();
    const start = outbox.now();
    outbox.write(9);
    for (const s of outbox.readTick(start, outbox.now())) await publisher.publish(s);
    redis.trimTo(1); // Forces a fill.
    redis.failReads = 2;
    await redis.settle();
    expect(events.filter((e) => e.type === 'redis_error')).toHaveLength(2);
    expect(events.filter((e) => e.type === 'fill_error')).toHaveLength(1);
    expect(checker.seen.size).toBe(9);
    expect(checker.violations).toEqual([]);
    await subscriber.stop();
    expect(events.at(-1)).toEqual({ type: 'stopped' });
  });

  it('a relay that resumes from an older snapshot (failover) causes no gap and no loss', async () => {
    const outbox = new Outbox();
    const { redis, publisher, subscriber, checker } = setup(outbox, true);
    await subscriber.start();
    const s0 = outbox.now();
    outbox.write(4);
    const s1 = outbox.now();
    for (const s of outbox.readTick(s0, s1)) await publisher.publish(s);
    outbox.write(4);
    const s2 = outbox.now();
    // The leader dies after the control page of (s1, s2]; the next leader resumes from s0.
    const partial = [...outbox.readTick(s1, s2)];
    await publisher.publish(partial[0]!);
    outbox.write(2);
    for (const s of outbox.readTick(s0, outbox.now())) await publisher.publish(s);
    await redis.settle();
    expect(checker.violations).toEqual([]);
    expect(checker.seen.size).toBe(outbox.rows.length);
    expect(subscriber.lastSnapshot!.xmax).toBe(outbox.now().xmax);
    await subscriber.stop();
  });

  it('a deleted stream (Redis restart without persistence) is caught up at the next entry', async () => {
    const outbox = new Outbox();
    const { redis, publisher, subscriber, checker } = setup(outbox, true);
    await subscriber.start();
    const s0 = outbox.now();
    outbox.write(5);
    const s1 = outbox.now();
    for (const s of outbox.readTick(s0, s1)) await publisher.publish(s);
    redis.trimTo(0); // Gone before the pod read it: nothing to read until the next tick.
    outbox.write(1);
    for (const s of outbox.readTick(s1, outbox.now())) await publisher.publish(s);
    await redis.settle();
    expect(checker.seen.size).toBe(6);
    expect(checker.violations).toEqual([]);
    await subscriber.stop();
  });

  it('a vanished stream on a database that then goes quiet is caught up by the idle check', async () => {
    const outbox = new Outbox();
    const { redis, publisher, subscriber, checker, events } = setup(outbox, true, {
      idleCheckMs: 0,
    });
    await subscriber.start();
    const s0 = outbox.now();
    outbox.write(5);
    for (const s of outbox.readTick(s0, outbox.now())) await publisher.publish(s);
    redis.trimTo(0); // Gone, and nothing more will ever be written.
    for (let i = 0; i < 100 && checker.seen.size < 5; i++) {
      redis.release(); // An empty read (the BLOCK timeout).
      await sleep(1);
    }
    expect(checker.seen.size).toBe(5);
    expect(events.find((e) => e.type === 'filled')).toMatchObject({ reason: 'idle', rows: 5 });
    expect(checker.violations).toEqual([]);
    await subscriber.stop();
  });

  it('property: whatever Redis loses, corrupts or repeats, the feed stays contiguous and complete', async () => {
    type Op =
      | { t: 'write'; n: number }
      | { t: 'tick'; crashAfter: number | null; pauseAt: number | null }
      | { t: 'failover'; back: number }
      | { t: 'trim'; keep: number }
      | { t: 'corrupt' }
      | { t: 'dup' }
      | { t: 'zombie'; back: number }
      | { t: 'redisError' }
      | { t: 'settle' };
    // Weighted toward writes, ticks and trims: the interesting failures need whole ticks to be
    // trimmed before the pod reads them.
    const op = fc.oneof(
      {
        weight: 4,
        arbitrary: fc.record({
          t: fc.constant('write' as const),
          n: fc.integer({ min: 1, max: 6 }),
        }),
      },
      {
        weight: 4,
        arbitrary: fc.record({
          t: fc.constant('tick' as const),
          crashAfter: fc.option(fc.integer({ min: 0, max: 3 }), { nil: null, freq: 3 }),
          // Let the pod read the first entries of the tick before the rest is written, so later
          // trims can leave a hole in the middle of the tick it is passing on.
          pauseAt: fc.option(fc.integer({ min: 1, max: 3 }), { nil: null, freq: 2 }),
        }),
      },
      {
        weight: 1,
        arbitrary: fc.record({
          t: fc.constant('failover' as const),
          back: fc.integer({ min: 1, max: 3 }),
        }),
      },
      // XADD MAXLEN never empties the stream: the newest entry always survives.
      {
        weight: 3,
        arbitrary: fc.record({
          t: fc.constant('trim' as const),
          keep: fc.integer({ min: 1, max: 4 }),
        }),
      },
      { weight: 1, arbitrary: fc.constant({ t: 'corrupt' as const }) },
      { weight: 1, arbitrary: fc.constant({ t: 'dup' as const }) },
      // A zombie leader (or a retried write) re-adds an old entry after newer ones.
      {
        weight: 1,
        arbitrary: fc.record({
          t: fc.constant('zombie' as const),
          back: fc.integer({ min: 1, max: 8 }),
        }),
      },
      { weight: 1, arbitrary: fc.constant({ t: 'redisError' as const }) },
      { weight: 2, arbitrary: fc.constant({ t: 'settle' as const }) },
    );

    await fc.assert(
      fc.asyncProperty(fc.array(op, { minLength: 1, maxLength: 40 }), async (ops: Op[]) => {
        const outbox = new Outbox();
        const { redis, publisher, subscriber, checker, start } = setup(outbox, true);
        await subscriber.start();
        let prev = start;
        const completed: PgSnapshot[] = [start];
        let last = start;
        const settle = async () => {
          await redis.settle();
          const now = subscriber.lastSnapshot!;
          if (!isSnapshotLeq(last, now)) checker.violations.push('lastSnapshot moved backwards');
          last = now;
        };
        for (const o of ops) {
          switch (o.t) {
            case 'write':
              outbox.write(o.n);
              break;
            case 'tick': {
              const cur = outbox.now();
              const steps = [...outbox.readTick(prev, cur)];
              const n = o.crashAfter === null ? steps.length : Math.min(o.crashAfter, steps.length);
              for (const [i, s] of steps.slice(0, n).entries()) {
                if (i === o.pauseAt) await settle();
                await publisher.publish(s);
              }
              if (n === steps.length) {
                prev = cur;
                completed.push(cur);
              }
              break;
            }
            case 'failover':
              prev = completed[Math.max(0, completed.length - 1 - o.back)]!;
              break;
            case 'trim':
              redis.trimTo(o.keep);
              break;
            case 'corrupt':
              redis.corruptNext = true;
              break;
            case 'dup': {
              const last = redis.entries.at(-1);
              if (last) redis.entries.push({ n: redis.next++, fields: last.fields });
              break;
            }
            case 'zombie': {
              const old = redis.history.at(-o.back);
              if (old) redis.entries.push({ n: redis.next++, fields: old });
              break;
            }
            case 'redisError':
              redis.failReads += 1;
              break;
            case 'settle':
              await settle();
              break;
          }
        }
        const cur = outbox.now();
        for (const s of outbox.readTick(prev, cur)) await publisher.publish(s);
        await settle();
        await subscriber.stop();
        expect(checker.violations).toEqual([]);
        expect(checker.seen.size).toBe(outbox.rows.length);
        expect(subscriber.lastSnapshot!.xmax).toBe(cur.xmax);
      }),
      {
        numRuns: 300,
        examples: [
          // Whole ticks trimmed, and the next tick's first entry kept: a gap at index 0.
          [
            [
              { t: 'write', n: 2 },
              { t: 'tick', crashAfter: null, pauseAt: null },
              { t: 'write', n: 2 },
              { t: 'tick', crashAfter: null, pauseAt: null },
              { t: 'trim', keep: 1 },
              { t: 'settle' },
            ],
          ],
          // A complete old tick re-added after the pod moved past it must not move it back.
          [
            [
              { t: 'write', n: 2 },
              { t: 'tick', crashAfter: null, pauseAt: null },
              { t: 'write', n: 2 },
              { t: 'tick', crashAfter: null, pauseAt: null },
              { t: 'settle' },
              { t: 'zombie', back: 2 },
              { t: 'settle' },
            ],
          ],
        ],
      },
    );
  });
});
