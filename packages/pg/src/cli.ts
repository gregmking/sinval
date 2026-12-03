// sinval: schema and contract commands for apps that emit from SQL (ADR-009).
//
//   sinval schema ensure  [--schema public]
//   sinval contract sync  --contract ./dist/contract.js [--export contract] [--schema public]
//
// The database comes from --database-url or DATABASE_URL.
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import type { SinvalContract } from '@sinvaljs/core';
import { syncSinvalContract } from './contract-sync.js';
import { ensureSinvalSchema } from './schema.js';

const USAGE = `Usage:
  sinval schema ensure [--schema <name>] [--database-url <url>]
      Create or upgrade the outbox, its partitions, the SQL emit functions and the contract tables.

  sinval contract sync --contract <module> [--export <name>] [--schema <name>] [--database-url <url>]
      Write a contract's scopes and event types to the contract tables, so sinval_emit_hint
      rejects events, scopes and parameter names the contract doesn't define.
      <module> is a JavaScript (or, on Node versions that strip types, TypeScript) module; the
      contract is its <name> export (default "contract", then the default export).

The database URL defaults to $DATABASE_URL.`;

type AnyContract = SinvalContract<never, never>;

function isContract(value: unknown): value is AnyContract {
  return (
    value !== null &&
    typeof value === 'object' &&
    'scopes' in value &&
    'events' in value &&
    'validateEmit' in value
  );
}

export async function main(argv: readonly string[]): Promise<number> {
  const { values, positionals } = parseArgs({
    args: [...argv],
    allowPositionals: true,
    options: {
      schema: { type: 'string', default: 'public' },
      'database-url': { type: 'string' },
      contract: { type: 'string' },
      export: { type: 'string' },
      help: { type: 'boolean', short: 'h' },
    },
  });
  const command = positionals.join(' ');
  if (values.help === true || (command !== 'schema ensure' && command !== 'contract sync')) {
    console.log(USAGE);
    return values.help === true ? 0 : 1;
  }
  const url = values['database-url'] ?? process.env.DATABASE_URL;
  if (url === undefined || url === '') {
    console.error('No database: pass --database-url or set DATABASE_URL.');
    return 1;
  }

  let contract: AnyContract | undefined;
  if (command === 'contract sync') {
    if (values.contract === undefined) {
      console.error('contract sync needs --contract <module>.');
      return 1;
    }
    const mod = (await import(pathToFileURL(path.resolve(values.contract)).href)) as Record<
      string,
      unknown
    >;
    const candidate =
      values.export !== undefined ? mod[values.export] : (mod.contract ?? mod.default);
    if (!isContract(candidate)) {
      console.error(
        `${values.contract} has no contract export${values.export !== undefined ? ` named "${values.export}"` : ''} (made with defineSinvalContract).`,
      );
      return 1;
    }
    contract = candidate;
  }

  const pg = await import('pg').catch(() => null);
  if (pg === null) {
    console.error('The sinval CLI needs the "pg" package: npm install pg');
    return 1;
  }
  const client = new pg.default.Client({ connectionString: url });
  await client.connect();
  try {
    if (contract === undefined) {
      const result = await ensureSinvalSchema(client, { schema: values.schema });
      console.log(
        `Schema "${values.schema}" is ready: ${result.partitions.length} outbox partitions, ` +
          `${result.runwayTxids} transaction IDs of runway.`,
      );
    } else {
      const result = await syncSinvalContract(client, contract, { schema: values.schema });
      console.log(
        `Synced ${result.scopes} scopes and ${result.events} event types to schema "${values.schema}".`,
      );
      if (result.scopesWithoutParamNames.length > 0) {
        console.log(
          `Parameter names unknown (not checked in SQL) for: ${result.scopesWithoutParamNames.join(', ')}`,
        );
      }
    }
  } finally {
    await client.end();
  }
  return 0;
}
