---
title: Guarantees and verification
description: The seven invariants sinval states, and how each is tested.
---

| Invariant                    | Meaning                                                                                                      |
| :--------------------------- | :----------------------------------------------------------------------------------------------------------- |
| I-1 No lost events           | Every committed hint is delivered, whatever order transactions commit in and however often clients reconnect |
| I-2 Maintenance never blocks | Creating and retiring partitions never blocks writers                                                        |
| I-3 Tenant isolation         | A connection never receives another tenant's hints, even on an identical scope key                           |
| I-4 Revocation first         | Once access is revoked, no hint that committed after the revocation reaches that connection                  |
| I-5 Exact resume             | A reconnect replays exactly what was missed, or says `resync_required` once                                  |
| I-6 Client cache             | An older response never overwrites newer data, and bursts cost a bounded number of refetches                 |
| I-7 Multi-instance fan-out   | Every instance delivers every hint exactly once, through leader failover and stream trims                    |

## How they are checked

Each invariant has integration tests against real PostgreSQL (14, 15, 16 and 17 in CI) and, for
fan-out, real Redis 7 and Valkey 8. The tests follow three rules
([ADR-008](https://github.com/gregmking/sinval/blob/main/docs/adr/008-falsifiable-verification-and-benchmarks.md)):

- **A negative control must fail them.** A naive `BIGSERIAL` poller and a naive resume cursor lose
  events on the same workload sinval passes. A consumer-group fan-out loses hints. A caching
  authorizer lets a revoked user back in.
- **Breaking the line that makes a property hold must fail them.** Each gate was mutation-checked.
- **Injected faults must provably happen.** Chaos tests assert that their disconnects, stream trims
  and failovers actually hit.

The delivery protocol is also specified in TLA+
([`spec/sinval.tla`](https://github.com/gregmking/sinval/blob/main/spec/sinval.tla)). The TLC model
checker explores every reachable state at small bounds on every pull request, and a variant with a
naive cursor rule must produce a counterexample. Larger bounds are sampled nightly.
[`spec/README.md`](https://github.com/gregmking/sinval/blob/main/spec/README.md) lists exactly what
each check covers.

These checks show the properties held on the schedules they ran. They are evidence, not proof.

## What is not guaranteed

- **Exactly-once across drops.** Hints may repeat after a mid-tick disconnect or a leader
  failover. They are invalidations, so a repeat costs at most a refetch.
- **Commit order within a tick.** Hints in one tick are ordered by transaction id, which is start
  order, not commit order. Revocations are applied before the tick's hints for that reason.
- **Fenced responses under `READ COMMITTED`.** Epochs need `REPEATABLE READ`; see
  [Epochs](/sinval/concepts/epochs/).
- **Values in SQL emits.** The database checks event and parameter _names_ against a synced
  contract, but not parameter _values_; see
  [Emitting from SQL](/sinval/guides/emitting-from-sql/#check-hints-against-your-contract).

## Performance

From the [v1 benchmarks](https://github.com/gregmking/sinval/blob/main/benchmarks/v1-results.md)
(GitHub Actions runner, PostgreSQL 17, Valkey 8, medians of 5 runs). They show the shape of each
trade-off, not a capacity figure:

- **Commit to browser:** about 33 ms at p50 for sparse writes with polling, and 2 ms with `notify`
  wakeups. Under load (8 writers), 21 ms with polling.
- **Sustained writes:** about 4,400 commits/s with polling, with no hint lost in any run.
- **Two instances through Valkey:** +1.5 ms at p50 under load, compared with one process.
- **Idle cost:** 4 small queries per second.
- **Retention:** dropping partitions left 1.3 MB and no dead tuples; `DELETE` left 9.8 MB and
  60,000 dead tuples.
- **Bursts:** 500 writes over 1 s seen by 100 viewers with 3 queries each cost 1,128 refetches,
  instead of 150,000 without coalescing.
