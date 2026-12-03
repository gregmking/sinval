import { describe, expect, it } from 'vitest';
import { defineSinvalContract, type StandardSchemaV1 } from '@sinvaljs/core';
import { createContractHelpers } from './contract-helpers.js';

function objectSchema<T extends Readonly<Record<string, string>>>(
  keys: readonly (keyof T & string)[],
): StandardSchemaV1<T, T> {
  return {
    '~standard': {
      version: 1,
      vendor: 'test',
      validate(value: unknown) {
        if (typeof value !== 'object' || value === null) {
          return { issues: [{ message: 'expected object' }] };
        }
        const record = value as Record<string, unknown>;
        for (const key of keys) {
          if (typeof record[key] !== 'string' || record[key].length === 0) {
            return { issues: [{ message: `${key} must be a non-empty string` }] };
          }
        }
        return { value: record as T };
      },
    },
  };
}

describe('createContractHelpers', () => {
  const contract = defineSinvalContract({
    scopes: {
      workspace: objectSchema<{ workspaceId: string }>(['workspaceId']),
      item: objectSchema<{ workspaceId: string; itemId: string }>(['workspaceId', 'itemId']),
      run: objectSchema<{ runId: string }>(['runId']),
    },
    events: {
      'item.changed': { scope: 'workspace', hasEntityId: true },
      'run.committed': { scope: 'workspace', hasEntityId: true },
      'run.step': { scope: 'run', hasEntityId: true },
    },
  });

  const sinval = createContractHelpers(contract);

  it('encodes scope keys and builds typed sinvalMeta and cutover options', () => {
    expect(sinval.scope('workspace', { workspaceId: 'w1' })).toBe('workspace:workspaceId=w1');

    const meta = sinval.meta({
      scope: ['workspace', { workspaceId: 'w1' }],
      events: ['item.changed'],
      entityId: 'e-1',
    });
    expect(meta).toEqual({
      sinval: {
        scopes: ['workspace:workspaceId=w1'],
        events: ['item.changed'],
        entityId: 'e-1',
      },
    });

    const multi = sinval.meta({
      scopes: [
        ['workspace', { workspaceId: 'w1' }],
        ['item', { workspaceId: 'w1', itemId: 'i-2' }],
      ],
    });
    expect(multi).toEqual({
      sinval: {
        scopes: ['workspace:workspaceId=w1', 'item:itemId=i-2&workspaceId=w1'],
      },
    });

    const cutover = sinval.cutover({
      queryKey: ['run', 'r-1'],
      scope: ['workspace', { workspaceId: 'w1' }],
      events: ['run.committed'],
      entityId: 'r-1',
      streamDone: false,
    });
    expect(cutover).toEqual({
      queryKey: ['run', 'r-1'],
      scopeKey: 'workspace:workspaceId=w1',
      events: ['run.committed'],
      entityId: 'r-1',
      streamDone: false,
    });
  });

  it('rejects empty scopes, invalid scope params, and unknown runtime events', () => {
    expect(() => sinval.meta({})).toThrow(/requires `scope` or a non-empty `scopes`/);
    expect(() => sinval.scope('workspace', { workspaceId: '' })).toThrow(/non-empty string/);
    expect(() =>
      sinval.meta({
        scope: ['workspace', { workspaceId: 'w1' }],
        // @ts-expect-error unknown event name must fail typechecking
        events: ['item.renamed'],
      }),
    ).toThrow(/Unknown contract event/);
    expect(() =>
      sinval.cutover({
        queryKey: ['run', 'r-1'],
        // @ts-expect-error unknown event name must fail typechecking
        events: ['run.unknown'],
        entityId: 'r-1',
        streamDone: false,
      }),
    ).toThrow(/Unknown contract event/);
  });

  it('rejects mismatched scope names or params at compile time', () => {
    const typeCheckOnly = () => {
      // @ts-expect-error unknown scope name
      sinval.scope('project', { projectId: 'p1' });
      // @ts-expect-error wrong param name for workspace scope
      sinval.scope('workspace', { wsId: 'w1' });
      // @ts-expect-error a scope name paired with another scope's params
      sinval.meta({ scope: ['workspace', { runId: 'r1' }] });
    };
    expect(typeof typeCheckOnly).toBe('function');
  });

  // A hint reaches a query only through one of its scope keys, and each event is emitted in one
  // scope. An event from a scope the query doesn't subscribe to would silently never fire.
  it('rejects events that belong to a scope the query does not subscribe to', () => {
    expect(() =>
      sinval.meta({
        scope: ['workspace', { workspaceId: 'w1' }],
        // @ts-expect-error run.step is emitted in the run scope, not workspace
        events: ['run.step'],
      }),
    ).toThrow(/emitted in scope "run", which this query does not subscribe to \(workspace\)/);

    expect(() =>
      sinval.cutover({
        queryKey: ['run', 'r-1'],
        scope: ['workspace', { workspaceId: 'w1' }],
        // @ts-expect-error run.step is emitted in the run scope, not workspace
        events: ['run.step'],
        entityId: 'r-1',
        streamDone: false,
      }),
    ).toThrow(/emitted in scope "run"/);

    // Allowed: every event belongs to one of the subscribed scopes.
    expect(
      sinval.meta({
        scopes: [
          ['workspace', { workspaceId: 'w1' }],
          ['run', { runId: 'r-1' }],
        ],
        events: ['item.changed', 'run.step'],
      }).sinval.events,
    ).toEqual(['item.changed', 'run.step']);

    // A cutover without a scope listens on every scope, so any contract event is allowed.
    expect(
      sinval.cutover({
        queryKey: ['run', 'r-1'],
        events: ['run.step'],
        entityId: 'r-1',
        streamDone: false,
      }).events,
    ).toEqual(['run.step']);
  });

  it('accepts only the contract’s own events, not inherited object keys', () => {
    expect(() =>
      sinval.meta({
        scope: ['workspace', { workspaceId: 'w1' }],
        // @ts-expect-error not a contract event
        events: ['toString'],
      }),
    ).toThrow(/Unknown contract event "toString"/);
    expect(() =>
      sinval.cutover({
        queryKey: ['run', 'r-1'],
        // @ts-expect-error not a contract event
        events: ['constructor'],
        entityId: 'r-1',
        streamDone: false,
      }),
    ).toThrow(/Unknown contract event "constructor"/);
  });
});
