import fc from 'fast-check';
import { describe, expect, it } from 'vitest';
import { SinvalProtocolModel, type FrameRule, type ModelAction } from './history-checker.js';

const actionArb: fc.Arbitrary<ModelAction> = fc.oneof(
  { weight: 5, arbitrary: fc.constant<ModelAction>({ type: 'begin' }) },
  { weight: 5, arbitrary: fc.nat(10).map((txIndex): ModelAction => ({ type: 'commit', txIndex })) },
  { weight: 2, arbitrary: fc.nat(10).map((txIndex): ModelAction => ({ type: 'abort', txIndex })) },
  {
    weight: 4,
    arbitrary: fc.boolean().map((persistNow): ModelAction => ({ type: 'leaderTick', persistNow })),
  },
  { weight: 2, arbitrary: fc.constant<ModelAction>({ type: 'brokerTrimHead' }) },
  { weight: 4, arbitrary: fc.constant<ModelAction>({ type: 'podConsumeTick' }) },
  {
    weight: 2,
    arbitrary: fc
      .nat(3)
      .map((interruptAfter): ModelAction => ({ type: 'podConsumeTick', interruptAfter })),
  },
  {
    weight: 2,
    arbitrary: fc.boolean().map((useV1x): ModelAction => ({ type: 'clientDisconnect', useV1x })),
  },
  { weight: 3, arbitrary: fc.constant<ModelAction>({ type: 'clientReconnect' }) },
  { weight: 2, arbitrary: fc.constant<ModelAction>({ type: 'dropPartition' }) },
  { weight: 1, arbitrary: fc.constant<ModelAction>({ type: 'leaderFailover' }) },
);

function runSchedule(actions: readonly ModelAction[], frameRule: FrameRule): SinvalProtocolModel {
  const model = new SinvalProtocolModel(2n, frameRule);
  for (const action of actions) {
    model.step(action);
    model.assertInvariants();
  }
  return model;
}

describe('SinvalProtocolModel property-based history checker (TLA+ mirror)', () => {
  it('holds all 4 protocol safety invariants across 500 randomized schedules', () => {
    fc.assert(
      fc.property(fc.array(actionArb, { minLength: 10, maxLength: 80 }), (actions) => {
        const model = new SinvalProtocolModel(2n);
        for (const action of actions) {
          model.step(action);
          model.assertInvariants();
        }
      }),
      { numRuns: 500 },
    );
  });

  it('guarantees exact-once delivery across 300 randomized normal-operation schedules', () => {
    const normalActionArb: fc.Arbitrary<ModelAction> = fc.oneof(
      { weight: 5, arbitrary: fc.constant<ModelAction>({ type: 'begin' }) },
      {
        weight: 5,
        arbitrary: fc.nat(10).map((txIndex): ModelAction => ({ type: 'commit', txIndex })),
      },
      {
        weight: 2,
        arbitrary: fc.nat(10).map((txIndex): ModelAction => ({ type: 'abort', txIndex })),
      },
      { weight: 4, arbitrary: fc.constant<ModelAction>({ type: 'leaderTick', persistNow: true }) },
      { weight: 4, arbitrary: fc.constant<ModelAction>({ type: 'podConsumeTick' }) },
      {
        weight: 2,
        arbitrary: fc.constant<ModelAction>({ type: 'clientDisconnect', useV1x: false }),
      },
      { weight: 3, arbitrary: fc.constant<ModelAction>({ type: 'clientReconnect' }) },
      { weight: 2, arbitrary: fc.constant<ModelAction>({ type: 'dropPartition' }) },
    );

    fc.assert(
      fc.property(fc.array(normalActionArb, { minLength: 10, maxLength: 80 }), (actions) => {
        const model = new SinvalProtocolModel(2n);
        for (const action of actions) {
          model.step(action);
          model.assertInvariants();
        }
      }),
      { numRuns: 300 },
    );
  });

  it('checks NoSkippedCommittedEvent after a resync instead of disabling it', () => {
    const model = new SinvalProtocolModel(2n);
    // Client goes away, three transactions commit, the oldest partition is dropped, client returns.
    for (const a of [
      { type: 'clientDisconnect', useV1x: false },
      { type: 'begin' },
      { type: 'commit', txIndex: 0 },
      { type: 'begin' },
      { type: 'commit', txIndex: 0 },
      { type: 'begin' },
      { type: 'commit', txIndex: 0 },
      { type: 'leaderTick', persistNow: true },
      { type: 'dropPartition' },
      { type: 'clientReconnect' },
    ] satisfies ModelAction[]) {
      model.step(a);
      model.assertInvariants();
    }
    expect(model.minRetainedTxid).toBeGreaterThan(1n);
    expect([...model.clientRefetched].sort()).toEqual([1n, 2n, 3n]);

    // A later commit must still be delivered: the invariant keeps checking after the resync.
    model.step({ type: 'begin' });
    model.step({ type: 'commit', txIndex: 0 });
    model.step({ type: 'leaderTick', persistNow: true });
    model.clientSnap = model.currentSnapshot(); // Pretend the cursor advanced without delivery.
    expect(() => {
      model.assertInvariants();
    }).toThrow(/NoSkippedCommittedEvent/);
  });

  it('per-frame cursor rule: a drop mid-tick loses hints with the naive rule but not the safe one', () => {
    const schedule: ModelAction[] = [
      { type: 'begin' },
      { type: 'begin' },
      { type: 'commit', txIndex: 0 },
      { type: 'commit', txIndex: 0 },
      { type: 'leaderTick', persistNow: true },
      { type: 'podConsumeTick', interruptAfter: 1 },
      { type: 'clientReconnect' },
    ];
    expect(() => runSchedule(schedule, 'naive')).toThrow(/NoSkippedCommittedEvent/);

    const safe = runSchedule(schedule, 'safe');
    expect([...safe.clientDelivered].sort()).toEqual([1n, 2n]);
    expect(safe.clientDupCount).toBe(1); // The first frame is replayed: at-least-once.
  });

  it('random search finds the naive-rule loss and none under the safe rule', () => {
    const schedules = fc.array(actionArb, { minLength: 10, maxLength: 80 });
    const naive = fc.check(
      fc.property(schedules, (actions) => {
        runSchedule(actions, 'naive');
      }),
      { numRuns: 2000, seed: 42 },
    );
    expect(naive.failed).toBe(true);
    expect(String(naive.errorInstance)).toMatch(/NoSkippedCommittedEvent/);

    fc.assert(
      fc.property(schedules, (actions) => {
        runSchedule(actions, 'safe');
      }),
      { numRuns: 2000, seed: 42 },
    );
  });
});
