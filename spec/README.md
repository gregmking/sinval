# Formal model

`sinval.tla` models the delivery protocol: transactions that commit in any order, relay
snapshot-diff ticks, the broker log (including trim gaps), leader failover, `xid8` partition drops
with the `min_retained_txid` horizon, `v1`/`v1x` reconnect cursors, `resync_required`, and client
connections that drop between any two SSE frames of a tick (the per-frame cursor rule, ADR-002).

TLC checks four safety invariants:

| Invariant                       | Meaning                                                                                                    |
| :------------------------------ | :--------------------------------------------------------------------------------------------------------- |
| `NoSkippedCommittedEvent`       | Every committed event visible in the client's cursor was delivered or covered by a resync refetch.         |
| `NoUnsafePartitionDrop`         | No open transaction ever has a txid below the retention horizon.                                           |
| `ExactOnceUnderNormalOperation` | Without `v1x` fallback, failover, or a mid-tick drop, nothing is delivered twice.                          |
| `NoAbortedEventDelivered`       | Rolled-back transactions are never delivered.                                                              |

## What is checked, and how thoroughly

| Config              | Bounds                                          | Mode                          | Runs                   |
| :------------------ | :---------------------------------------------- | :---------------------------- | :--------------------- |
| `sinval.cfg`        | 3 txids, ≤ 2 queued broker ticks, ≤ 1 duplicate | **Exhaustive** (every state)  | Every push and PR      |
| `sinval-naive.cfg`  | Same, naive frame rule, no failover/fallback    | Exhaustive, must **fail**     | Every push and PR      |
| `sinval-deep.cfg`   | 4 txids, ≤ 3 queued broker ticks, ≤ 2 duplicates | Random simulation (sampling) | Nightly and on demand  |

- **Exhaustive** means TLC visited every reachable state within those bounds; the invariants hold
  for all of them. Most protocol bugs need only a few transactions to show up: three are enough
  for out-of-order commits, an open transaction straddling a tick, and a mid-tick drop.
- **Negative control:** `sinval-naive.cfg` swaps in the naive frame rule (`cur` on every frame).
  CI requires TLC to find a `NoSkippedCommittedEvent` violation there, which shows the model can
  catch lost events rather than passing trivially.
- **Simulation** walks long random behaviors at larger bounds for a fixed time budget
  (`tla-deep.yml`). It finds deeper counterexamples but proves nothing about the states it did
  not visit. An exhaustive run at these bounds was stopped after 30 minutes with 182 million
  distinct states found and the queue still growing.

`packages/verify/src/history-checker.ts` is an executable mirror of the same model, exercised with
fast-check on every unit-test run. Keep the two in sync.

## Running locally

```bash
curl -fsSL -o tla2tools.jar https://github.com/tlaplus/tlaplus/releases/download/v1.8.0/tla2tools.jar
java -cp tla2tools.jar tlc2.TLC -workers auto -config spec/sinval.cfg spec/sinval.tla
java -cp tla2tools.jar tlc2.TLC -simulate -depth 100 -workers auto -config spec/sinval-deep.cfg spec/sinval.tla
```
