# ADR-008: Falsifiable Verification Harness and Benchmark Methodology

- **Status:** Accepted
- **Date:** 2026-12-02

## Context

sinval's value rests on claims that are easy to state and easy to get subtly wrong: no
invalidation is lost when transactions commit out of order, no tenant sees another tenant's
hints, a revocation beats every later hint, a reconnect replays exactly what was missed, the
client cache never goes backwards, and every pod delivers every hint. A test suite that only
passes is weak evidence for any of these. A test that would pass against a broken implementation
proves nothing.

Benchmarks carry a similar risk in a different form: a number without its conditions invites a
capacity claim the measurement cannot support.

## Decision

### 1. Every correctness claim is paired with evidence that the test can fail

Each invariant in `packages/verify` comes with at least one of:

- **A negative control**: the naive design, run through the same test, observably fails. The
  harness keeps them as tests, so they keep failing for the right reason.
- **A mutation check**: the specific line that makes the property hold is broken on purpose, and
  the test written for it must fail. These are run by hand when a gate is written, and recorded
  in the ADR that owns the gate.
- **A fault that is proven to have happened**: chaos tests assert that their faults really hit
  (errors observed, connections cut, resyncs or fills reported), so a test cannot pass because
  the fault silently missed.

| Invariant                    | Gate                                                    | Falsified by                                                                                                                                      |
| :--------------------------- | :------------------------------------------------------ | :------------------------------------------------------------------------------------------------------------------------------------------------ |
| I-1 no lost events           | `mvcc-invariants.integration.test.ts`, TLA+ model       | Naive `BIGSERIAL` poller and naive resume cursor lose events on the same workload; TLC finds a counterexample for the naive frame rule (CI step). |
| I-2 maintenance never blocks | `mvcc-invariants.integration.test.ts`                   | Holds an emitting transaction open across partition creation and detach.                                                                          |
| I-3 tenant isolation         | `hub.integration.test.ts` (both adapters), RLS tests    | Two tenants on the same scope key with concurrent writers; RLS checked against a non-owner role.                                                  |
| I-4 revocation first         | `hub.integration.test.ts`, `fanout.integration.test.ts` | Disabling live revocation fails both I-4 tests (ADR-004).                                                                                         |
| I-5 exact resume             | `hub.integration.test.ts`, `fanout.integration.test.ts` | Retention loss must yield exactly one `resync_required`.                                                                                          |
| I-6 client cache             | `client.integration.test.ts`, `client-burst.test.ts`    | Negative control: the writer's raw snapshot lets a stale read overwrite a mutation (ADR-005); burst bounds checked against the uncoalesced count. |
| I-7 multi-pod fan-out        | `fanout.integration.test.ts`, `broker.test.ts`          | `XREADGROUP` negative control loses hints on both pods; mutating the subscriber's gap, mid-tick or stale rule fails the property test (ADR-006).  |

Randomized tests are seeded and replayable (`SINVAL_TEST_SEEDS`, fast-check seeds in failure
output). Property tests keep the rare cases random search found only after being weighted as
fixed `examples`, so they run on every build.

The I-3, I-4 and I-5 gate runs once per HTTP adapter (`@sinvaljs/fastify`, and
`createSinvalHandler` served by `@hono/node-server`). A guarantee is only as good as the path a
deployment uses: running the gate through the web handler found that it discarded a revocation's
final frame on close (ADR-004 §7).

### 2. Real dependencies, and stand-ins only where they are named

Integration tests run against real PostgreSQL (14 to 17 in CI) over real connections, and the
fan-out gate against real Redis 7 and Valkey 8 through real `ioredis` over TCP. Where a machine
has no Redis (local development on Windows/ARM), the same tests run against an in-process
stand-in that speaks enough of the Redis protocol; the test output says which ran. Nothing is
mocked above the network boundary in the gates.

### 3. Benchmarks measure, and say under what conditions

`pnpm bench` (`packages/verify/src/benchmarks.perf.ts`) writes a JSON record with the
environment (CPU, memory, Node, PostgreSQL version, whether Redis was real) and the results. The
CI workflow `bench.yml` runs it on a GitHub-hosted runner against PostgreSQL 17 and Valkey 8 and
publishes the JSON. `benchmarks/v1-results.md` reports those runs.

- **Latency** is measured from the writer's `COMMIT` acknowledgement to the SSE frame being
  parsed by a client, with both clocks in one process (`performance.now()`), so there is no
  clock skew. Every client's copy of every hint is a sample. Distributions are reported as
  p50/p95/p99/max, never as a mean alone.
- **Load patterns** are named and fixed: `sparse` (one writer, one hint every 100 ms) shows
  wakeup latency; `busy` (8 writers, 2,000 hints, no pause) shows latency under load and the
  commit rate the rig sustained. Each run uses its own entity ids so runs cannot match each
  other's hints.
- **Idle cost** counts the relay's queries (and, with Redis, stream entries) over a quiet
  window.
- **Retention** compares dropping partitions with `DELETE` on an unpartitioned copy of the same
  rows: bytes before and after, dead tuples (statistics flushed before reading), and time.
- **Repeats.** Every configuration runs `SINVAL_BENCH_REPEATS` times (default 5), each on a fresh
  schema, and the configurations being compared alternate their order from run to run (A then B,
  then B then A), so drift over the job does not favor one of them. The report gives the median
  across runs and the min–max range; the JSON keeps every run. A difference is reported as one
  only when the ranges do not overlap; otherwise the report says the runs could not tell them
  apart.

What the numbers do not mean: they are one machine per job, on shared CI hardware for the
published ones. They show the shape (poll vs notify, one process vs Redis fan-out, partitions vs
`DELETE`) and catch regressions in that shape; they are not a capacity planning figure for any
other deployment.

## Consequences

- Each new invariant needs a falsifier before it counts as verified; "it passes" alone is not
  accepted in review.
- The benchmarks have already paid for themselves: their first run showed an idle relay running
  about 19 queries/s and publishing empty ticks indefinitely, because persisting
  `leader_snapshot` is itself a write that moves the snapshot. The relay now persists after
  empty ticks at most every `idlePersistMs` (ADR-006 §4), and the fan-out gate checks that an
  idle deployment writes nothing to Redis.
- Writing the fan-out safety argument down (ADR-006) found that a vanished stream on a database
  that then goes quiet could delay a pod's catch-up without bound; the subscriber's idle check
  bounds it, with a test.
- Mutation checks are manual. Automating them (for example with Stryker) is possible future work;
  until then the ADR that owns a gate records which mutations it was checked against.
