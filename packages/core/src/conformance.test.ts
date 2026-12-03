import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { encodeScopeKey, type ScopeParamValue } from './contract.js';

interface Vectors {
  readonly vectors: readonly {
    readonly name: string;
    readonly scope: string;
    readonly params: Record<string, ScopeParamValue>;
    readonly key: string;
  }[];
  readonly invalidScopeNames: readonly string[];
}

const file = new URL('../conformance/scope-key-vectors.json', import.meta.url);
const spec = JSON.parse(readFileSync(file, 'utf8')) as Vectors;

describe('scope-key conformance vectors (TypeScript)', () => {
  it.each(spec.vectors.map((v) => [v.name, v] as const))('%s', (_, v) => {
    expect(encodeScopeKey(v.scope, v.params)).toBe(v.key);
  });

  it('rejects invalid scope names', () => {
    for (const name of spec.invalidScopeNames) {
      expect(() => encodeScopeKey(name, {}), name).toThrow(/Invalid scope name/);
    }
  });
});
