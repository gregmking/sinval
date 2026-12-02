import fc from 'fast-check';
import { describe, it } from 'vitest';
import { SinvalProtocolModel, type ModelAction } from './history-checker.js';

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
    arbitrary: fc.boolean().map((useV1x): ModelAction => ({ type: 'clientDisconnect', useV1x })),
  },
  { weight: 3, arbitrary: fc.constant<ModelAction>({ type: 'clientReconnect' }) },
  { weight: 2, arbitrary: fc.constant<ModelAction>({ type: 'dropPartition' }) },
  { weight: 1, arbitrary: fc.constant<ModelAction>({ type: 'leaderFailover' }) },
);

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
});
