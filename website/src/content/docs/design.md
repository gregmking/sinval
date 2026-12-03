---
title: Design records and verification
description: Why sinval is built the way it is, and how its guarantees are checked.
sidebar:
  label: Design records
---

The reasoning behind each design choice is recorded in architecture decision records in the
repository. Each one states the problem, the decision, the alternatives rejected, and the tests
that hold the decision in place.

| Record                                                                                                                      | Decides                                                                 |
| :-------------------------------------------------------------------------------------------------------------------------- | :---------------------------------------------------------------------- |
| [ADR-001](https://github.com/gregmking/sinval/blob/main/docs/adr/001-contentless-invalidation-first.md)                     | Hints carry no data; reads go through your API                          |
| [ADR-002](https://github.com/gregmking/sinval/blob/main/docs/adr/002-snapshot-diff-outbox-and-wakeups.md)                   | The snapshot-diff outbox, resume cursors, wakeups, pooler safety        |
| [ADR-003](https://github.com/gregmking/sinval/blob/main/docs/adr/003-xid8-partitioning-and-retention.md)                    | Partitioning by transaction id, and retention without dead tuples       |
| [ADR-004](https://github.com/gregmking/sinval/blob/main/docs/adr/004-sse-hub-isolation-revocation-and-backpressure.md)      | Hub isolation, revocation ordering, replay hand-off, bounded memory     |
| [ADR-005](https://github.com/gregmking/sinval/blob/main/docs/adr/005-tanstack-query-coalescing-jitter-and-epoch-fencing.md) | The client: reconnects, coalescing and jitter, epochs and fencing       |
| [ADR-006](https://github.com/gregmking/sinval/blob/main/docs/adr/006-redis-valkey-stream-fanout.md)                         | Fan-out through a Redis or Valkey stream, with PostgreSQL as the record |
| [ADR-007](https://github.com/gregmking/sinval/blob/main/docs/adr/007-stream-to-db-cutover.md)                               | Handing a live stream over to committed rows                            |
| [ADR-008](https://github.com/gregmking/sinval/blob/main/docs/adr/008-falsifiable-verification-and-benchmarks.md)            | How the guarantees are tested, and how benchmarks are run               |
| [ADR-009](https://github.com/gregmking/sinval/blob/main/docs/adr/009-polyglot-emission-and-standalone-service.md)           | Emitting from SQL in any language, and the standalone service           |

## Verification

- [Guarantees and verification](/sinval/concepts/guarantees/) summarizes the seven invariants and
  how they are tested.
- [`spec/`](https://github.com/gregmking/sinval/tree/main/spec) holds the TLA+ specification of the
  delivery protocol, and its README lists exactly what the model checker covers.
- [`benchmarks/v1-results.md`](https://github.com/gregmking/sinval/blob/main/benchmarks/v1-results.md)
  has the benchmark method and results.

## Background

- The essay
  [PostgreSQL commits out of order, and change feeds lose events](https://gregmking.com/writing/postgres-commits-out-of-order)
  explains the problem and the snapshot diff for a general audience.
- The [project page](https://gregmking.com/projects/sinval) replays each guarantee from a recorded
  run against a real deployment.
