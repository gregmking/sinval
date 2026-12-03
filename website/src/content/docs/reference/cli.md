---
title: The sinval CLI
description: Install the schema and sync a contract from the command line.
sidebar:
  label: sinval CLI
---

`@sinvaljs/pg` includes a `sinval` command. Run it with `npx`, with `pg` alongside:

```bash
npx -p @sinvaljs/pg -p pg sinval <command> [options]
```

The database comes from `--database-url` or the `DATABASE_URL` environment variable.

## sinval schema ensure

```bash
sinval schema ensure [--schema <name>] [--database-url <url>]
```

Creates or upgrades the outbox, its partitions, `sinval_meta`, the SQL functions and the (empty)
contract tables, in `--schema` (default `public`). Idempotent: run it from your migrations or
deploy step, and after every upgrade of `@sinvaljs/*`. Also tops up partitions, so a schedule of
this command can stand in for relay maintenance.

In TypeScript: `await ensureSinvalSchema(pool, { schema })`.

## sinval contract sync

```bash
sinval contract sync --contract <module> [--export <name>] [--schema <name>] [--database-url <url>]
```

Loads a JavaScript module (for example your compiled `./dist/contract.js`), takes its `contract`
export (or `--export <name>`, or its default export), and writes it to `sinval_contract_scopes`
and `sinval_contract_events`. From then on `sinval_emit_hint` checks hints against it. Syncing an
empty contract turns the check off.

In TypeScript: `await syncSinvalContract(pool, contract)`.

## The standalone service

`@sinvaljs/standalone` has its own command, `sinval-standalone` (or `npx @sinvaljs/standalone`),
configured with environment variables or `--config <file>`. See the
[configuration reference](/sinval/reference/standalone-configuration/).
