# ADR-006: Horizontal Fan-out with Redis/Valkey Streams: Per-Pod `XREAD`, PostgreSQL as the Source of Truth

- **Status:** Accepted
- **Date:** 2026-12-02

## Context

Until Milestone 4, every hub needed every relay tick, so the relay ran in the same process as the
hub (ADR-004 §8). One process holds every SSE connection. Real deployments run several API pods
behind a load balancer, and a client may land on any of them.

The relay has to stay single: one leader holds a PostgreSQL advisory lock and drains the outbox
(ADR-002). Its ticks have to reach every pod. Running a relay per pod with no lock would multiply
the outbox reads by the number of pods and give each pod its own tick boundaries; that is
correct but wasteful, and it puts N times the polling load on the database.

Redis and Valkey Streams are what most TypeScript teams already run, and behave the same on
Redis 7+ and Valkey 8+. The question is how to use them without making Redis a second source of
truth that can silently lose invalidations.

## Decision

### 1. Topology

- Every pod runs a `SinvalPgRelay`. The advisory lock elects one leader; the others wait, and
  take over within one poll interval if the leader's session dies (ADR-002).
- The leader's `onTick` is `SinvalRedisPublisher.publish`: each relay step (control page, hint
  page, `resync_required`) becomes one stream entry, `XADD <key> MAXLEN ~ N * ...`. The publish
  resolves once Redis has the entry; if the write fails, the relay retries the tick from its
  last completed snapshot, so a failed write is repeated, never skipped.
- Every pod runs a `SinvalRedisSubscriber` on its own connection, reading with plain
  **`XREAD BLOCK`**, and feeds its hub with `hub.onTick`.

**Never `XREADGROUP`.** A consumer group hands each entry to one consumer. With the pods as
consumers of one group, each pod sees part of the stream, and clients on the other pods miss
those hints. That is the natural design to reach for, and it is wrong for fan-out. The gate runs
it as a negative control.

### 2. Redis is a fast path, PostgreSQL is the truth

A Redis stream can lose entries in ways the outbox cannot: `MAXLEN` trims entries a slow pod has
not read yet; a leader can die halfway through a tick; Redis can restart without persistence; an
entry can be unreadable. The subscriber therefore never trusts the stream to be complete. It
checks continuity itself and reads anything missing from the outbox, which keeps every row for
the retention window anyway (ADR-003).

Each entry carries the tick's `(prev, cur]` snapshots and the step's index within the tick. The
subscriber keeps `lastSnapshot`, the end of the last tick it passed on in full, and handles each
entry with four rules:

1. **Next entry of the tick in progress** (same `(prev, cur]`, next index): pass it on. A final
   page or `resync_required` completes the tick and moves `lastSnapshot` to `cur`. A repeated
   index is skipped; a skipped index means entries are missing, so fill (below).
2. **Nothing new** (`cur ≤ lastSnapshot`): skip. A stale entry from a dead leader, a duplicate,
   or the rest of a tick that was just filled.
3. **A new tick that connects** (index 0 and `prev ≤ lastSnapshot`): start passing it on. It may
   overlap what was passed on (a new leader resumes from the persisted snapshot, which can be
   older); the hub already filters rows a connection has (ADR-004). It abandons any unfinished
   tick: a relay that failed mid-tick restarts that tick from the same `prev`.
4. **Anything else is a gap**: the tick starts past `lastSnapshot`, or the pod joined it midway.
   **Fill**: read `(lastSnapshot, cur]` from the outbox with `streamTick` (the relay's own
   tick reader) and pass it on as one tick. An unreadable entry fills up to the current
   snapshot.

**The invariant this gives the hub:** every tick passed on starts at or before `lastSnapshot`,
and `lastSnapshot` never moves backwards. Since a completed tick `(prev, cur]` with
`prev ≤ lastSnapshot` contains every row visible in `cur` and not in `lastSnapshot`, every row
committed by `lastSnapshot` has been passed on at least once.

Fills stream page by page. Non-final pages never move a cursor (ADR-002), so a fill that fails
midway is simply repeated: duplicates, never gaps. A fill past retention yields `resync_required`,
which the hub forwards (`retention_expired`).

**Starting point.** A subscriber reads the stream's last entry id first and takes the snapshot
second. Any tick ending after that snapshot took its end snapshot later still, so it was
published after that id and will be read. The subscriber must start before its hub accepts
connections, so every connection's starting snapshot is at or after it.

### 3. The hub refuses a broken feed

`SinvalHub` now checks the contiguity rule itself: if a page's `prev` is not covered by what a
live connection already has, the hub sends that connection `resync_required` with reason
`broker_gap` instead of moving its cursor over the gap. With the subscriber this never fires; it
turns any other broken feed (a custom broker, a consumer group) from silent loss into a loud
resync. In the negative control, that is exactly what happens.

### 4. Costs

- **Idle cost.** Consecutive empty ticks are merged (`(a, b]` and `(b, c]` with no rows make
  `(a, c]`) and published at most every `emptyTickFlushMs` (default 1 s). Separately, the relay
  now persists `leader_snapshot` after empty ticks at most every `idlePersistMs` (default 10 s):
  persisting is itself a write, so persisting after every empty tick kept an idle relay
  ticking, and publishing, forever (found by the benchmarks; see ADR-008).
- **Memory.** `MAXLEN ~ N` (default 10,000 entries) bounds Redis memory. An entry holds at most
  one relay page (`pageSize`, default 1000 rows of ids). Falling further behind than `N` costs a
  PostgreSQL read, not correctness. `~` trims only whole internal nodes (up to 100 entries or
  4 KB each by default), so the stream keeps at least `N` entries and often somewhat more; how
  far a pod can lag before it needs a fill is therefore at least `N` entries, not exactly `N`.
  The gate tests that need entries gone trim them exactly (`XTRIM MAXLEN n`): one that relied on
  `~` failed intermittently on real Redis and Valkey when a run produced too few entries to fill
  a node.
- **Connections.** Each pod holds one blocking Redis connection for reading and one for
  publishing, plus the relay's session connection (idle unless it is the leader).

## Consequences

- **Gate I-7** (`packages/verify/src/fanout.integration.test.ts`, real PostgreSQL, Redis 7 and
  Valkey 8 in CI, real `ioredis` over TCP): three pods (one without a relay) deliver every hint
  to every client, exactly once, with no fill carrying rows; an idle deployment writes nothing;
  the `XREADGROUP` negative control loses hints on both pods and the hub reports `broker_gap`;
  the leader's relay session is killed mid-storm and another pod takes over with no loss; a
  whole pod dies and its clients resume on another pod from `Last-Event-ID` with no loss; a pod
  stalled behind a trimmed stream fills from PostgreSQL; a pod stalled past retention resyncs
  its clients once; Redis connections are cut under every pod mid-storm (with retries and the
  offline queue disabled, so the cuts surface as errors); a revocation reaches a client on a
  non-leader pod before any later hint; and an agent run's tool-call writes reach viewers on
  either pod live, then the cutover hands off with no stale frame.
- **Unit level:** a property test drives the publisher and subscriber through random trims,
  partial ticks, leader failovers, duplicated and zombie entries, corrupt entries and Redis
  errors, checking that the feed stays contiguous, `lastSnapshot` never regresses, and every row
  arrives. Two fixed examples pin the cases random search finds rarely. Mutating the
  subscriber's gap rule, its mid-tick rule or its stale rule fails the property test; passing
  gaps through also fails four gate tests.
- **Trust.** Redis must be trusted for integrity: anyone who can `XADD` to the stream can fake a
  tick that moves pods' cursors past real rows (suppressing invalidations) or fake revocations
  (forcing reconnects). They cannot read or inject data, since hints are contentless and
  clients refetch through RLS. Use Redis ACLs so only the relay's user can write the stream,
  and TLS. See SECURITY.md.
- **Delayed, not lost.** If the stream key disappears (Redis restarted without persistence) after
  a tick was written but before a pod read it, the pod learns of the gap at the next entry and
  fills it then. If the database then goes quiet, there may be no next entry, so a pod that has
  read nothing for `idleCheckMs` (default 30 s) brings itself up to date from PostgreSQL anyway:
  the delay is bounded by that interval, at the cost of one usually empty diff query per pod per
  interval while idle. (The first draft of this ADR claimed a smaller bound that did not hold on
  a fully idle database; writing the argument down found it.)
- A stand-in Redis (enough of the protocol for streams and consumer groups) runs the gate locally
  where no Redis is installed; CI runs the same tests against real Redis 7 and Valkey 8.
