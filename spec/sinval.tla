------------------------------- MODULE sinval -------------------------------
(*
 * Formal TLA+ specification of the sinval snapshot-diff outbox, reconnect
 * cursor (exact v1 snapshot and v1x xmin-only fallback), xid8-range partition
 * retention drop, and advisory-locked relay leader failover with broker trim-gap
 * replay.
 *
 * Run with TLC:
 *   java -cp tla2tools.jar tlc2.TLC -config spec/sinval.cfg spec/sinval.tla
 *)
EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS
  MaxTxid,          \* Upper bound on allocated xid8 values in finite model check (e.g. 5)
  PartSpan,         \* xid8 width per partition (e.g. 2)
  AllowFallback,    \* TRUE to explore v1x xmin-only cursor fallback
  AllowFailover     \* TRUE to explore leader crash + Valkey trim-gap replay

Txids == 1..MaxTxid
PartBounds == { p * PartSpan + 1 : p \in 0..((MaxTxid \div PartSpan) + 1) }

VARIABLES
  nextTxid,         \* Next xid8 to allocate (starts at 1)
  txState,          \* [t \in Txids -> {"unused", "active", "committed", "aborted"}]
  outbox,           \* Set of emitted txids currently stored in retained partitions
  minRetainedTxid,  \* Lowest txid still retained (updated before partition detach)
  leaderSnap,       \* Current relay leader's last snapshot [xmin, xmax, xip]
  persistedSnap,    \* Snapshot persisted in sinval_meta.leader_snapshot
  brokerLog,        \* Sequence of tick records [prev, cur, events] in Valkey
  podSnap,          \* Replica pod's last applied snapshot
  clientConnected,  \* Boolean: is the client currently connected?
  clientCursorMode, \* "v1" (exact snapshot) or "v1x" (xmin-only fallback)
  clientSnap,       \* Client's last acknowledged snapshot (or xmin if v1x)
  clientDelivered,  \* Set of txids delivered to the client
  clientDupCount,   \* Count of duplicate deliveries to the client
  clientResynced,   \* Boolean: client received resync_required (invalidates all active queries)
  usedFallbackOrFailover \* Auxiliary flag tracking whether v1x or failover occurred

vars == <<
  nextTxid, txState, outbox, minRetainedTxid,
  leaderSnap, persistedSnap, brokerLog, podSnap,
  clientConnected, clientCursorMode, clientSnap,
  clientDelivered, clientDupCount, clientResynced,
  usedFallbackOrFailover
>>

\* Helper: active txids at the current state
ActiveTxids == { t \in Txids : txState[t] = "active" }

\* Helper: minimum of a nonempty finite set of naturals
MinSet(S) == CHOOSE x \in S : \A y \in S : x <= y

\* Compute pg_current_snapshot() -> [xmin, xmax, xip]
CurrentSnapshot ==
  LET act == ActiveTxids
      xm  == IF act = {} THEN nextTxid ELSE MinSet(act)
  IN [xmin |-> xm, xmax |-> nextTxid, xip |-> act]

\* Exact PostgreSQL pg_visible_in_snapshot(t, snap)
VisibleInSnapshot(t, snap) ==
  (t < snap.xmin) \/ (t < snap.xmax /\ ~(t \in snap.xip))

\* Snapshot partial order: a <= b iff every txid visible in a is also visible in b
SnapshotLeq(a, b) ==
  /\ a.xmin <= b.xmin
  /\ a.xmax <= b.xmax
  /\ \A t \in b.xip : t >= a.xmax \/ t \in a.xip

\* Snapshot-diff query between prev and cur over currently retained outbox rows
SnapshotDiff(prev, cur) ==
  { t \in outbox :
      t >= prev.xmin
      /\ t < cur.xmax
      /\ ~VisibleInSnapshot(t, prev)
      /\ VisibleInSnapshot(t, cur)
  }

\* Compact v1x xmin-only replay query from xmin to cur
XminReplay(xminVal, cur) ==
  { t \in outbox :
      t >= xminVal
      /\ t < cur.xmax
      /\ VisibleInSnapshot(t, cur)
  }

InitSnap == [xmin |-> 1, xmax |-> 1, xip |-> {}]

Init ==
  /\ nextTxid = 1
  /\ txState = [t \in Txids |-> "unused"]
  /\ outbox = {}
  /\ minRetainedTxid = 1
  /\ leaderSnap = InitSnap
  /\ persistedSnap = InitSnap
  /\ brokerLog = <<>>
  /\ podSnap = InitSnap
  /\ clientConnected = TRUE
  /\ clientCursorMode = "v1"
  /\ clientSnap = InitSnap
  /\ clientDelivered = {}
  /\ clientDupCount = 0
  /\ clientResynced = FALSE
  /\ usedFallbackOrFailover = FALSE

\* 1. Begin a write transaction and emit an invalidation row into sinval_outbox
BeginTxAndEmit ==
  /\ nextTxid <= MaxTxid
  /\ LET t == nextTxid IN
     /\ txState' = [txState EXCEPT ![t] = "active"]
     /\ outbox' = outbox \cup {t}
     /\ nextTxid' = nextTxid + 1
  /\ UNCHANGED <<
       minRetainedTxid, leaderSnap, persistedSnap, brokerLog, podSnap,
       clientConnected, clientCursorMode, clientSnap,
       clientDelivered, clientDupCount, clientResynced, usedFallbackOrFailover
     >>

\* 2. Commit an active transaction (arbitrary commit order!)
CommitTx(t) ==
  /\ txState[t] = "active"
  /\ txState' = [txState EXCEPT ![t] = "committed"]
  /\ UNCHANGED <<
       nextTxid, outbox, minRetainedTxid, leaderSnap, persistedSnap, brokerLog, podSnap,
       clientConnected, clientCursorMode, clientSnap,
       clientDelivered, clientDupCount, clientResynced, usedFallbackOrFailover
     >>

\* 3. Abort an active transaction (MVCC visibility hides aborted outbox rows)
AbortTx(t) ==
  /\ txState[t] = "active"
  /\ txState' = [txState EXCEPT ![t] = "aborted"]
  /\ outbox' = outbox \ {t}
  /\ UNCHANGED <<
       nextTxid, minRetainedTxid, leaderSnap, persistedSnap, brokerLog, podSnap,
       clientConnected, clientCursorMode, clientSnap,
       clientDelivered, clientDupCount, clientResynced, usedFallbackOrFailover
     >>

\* 4. Relay leader polls PostgreSQL via snapshot-diff and appends tick to broker
LeaderTick(persistNow) ==
  LET cur == CurrentSnapshot
      \* Only committed rows are visible to MVCC readers
      diff == { t \in SnapshotDiff(leaderSnap, cur) : txState[t] = "committed" }
  IN
  /\ cur /= leaderSnap
  /\ (persistNow \/ AllowFailover)
  /\ leaderSnap' = cur
  /\ persistedSnap' = IF persistNow THEN cur ELSE persistedSnap
  /\ brokerLog' = Append(brokerLog, [prev |-> leaderSnap, cur |-> cur, events |-> diff])
  /\ UNCHANGED <<
       nextTxid, txState, outbox, minRetainedTxid, podSnap,
       clientConnected, clientCursorMode, clientSnap,
       clientDelivered, clientDupCount, clientResynced, usedFallbackOrFailover
     >>

\* 5. Valkey MAXLEN ~ trims the head of brokerLog (simulating slow pod trim gap)
BrokerTrimHead ==
  /\ AllowFailover
  /\ Len(brokerLog) > 1
  /\ brokerLog' = Tail(brokerLog)
  /\ UNCHANGED <<
       nextTxid, txState, outbox, minRetainedTxid, leaderSnap, persistedSnap, podSnap,
       clientConnected, clientCursorMode, clientSnap,
       clientDelivered, clientDupCount, clientResynced, usedFallbackOrFailover
     >>

\* 6. Pod consumes latest tick from broker (or heals gap from Postgres if prev /= podSnap)
\*    Each subscriber filters out events already visible in its own clientSnap
\*    (protects against in-flight broker ticks that overlap a fresh reconnect replay).
PodConsumeTick ==
  /\ Len(brokerLog) > 0
  /\ LET entry == Head(brokerLog)
         gapDetected == (entry.prev /= podSnap)
         cur == entry.cur
         recovered ==
           IF ~gapDetected THEN entry.events
           ELSE IF podSnap.xmin < minRetainedTxid THEN {}
           ELSE { t \in SnapshotDiff(podSnap, cur) : txState[t] = "committed" }
         needsResync == gapDetected /\ (podSnap.xmin < minRetainedTxid)
         forClient == { t \in recovered : ~VisibleInSnapshot(t, clientSnap) }
         clientAlreadyCoversCur == SnapshotLeq(cur, clientSnap)
     IN
     /\ brokerLog' = Tail(brokerLog)
     /\ podSnap' = cur
     /\ IF clientConnected THEN
          IF needsResync THEN
            /\ clientResynced' = TRUE
            /\ IF ~clientAlreadyCoversCur THEN clientSnap' = cur ELSE UNCHANGED clientSnap
            /\ clientCursorMode' = "v1"
            /\ UNCHANGED <<clientDelivered, clientDupCount>>
          ELSE IF clientAlreadyCoversCur THEN
            UNCHANGED <<clientDelivered, clientDupCount, clientSnap, clientCursorMode, clientResynced>>
          ELSE
            /\ clientDelivered' = clientDelivered \cup forClient
            /\ clientDupCount' = clientDupCount + Cardinality(clientDelivered \cap forClient)
            /\ clientSnap' = cur
            /\ clientCursorMode' = "v1"
            /\ UNCHANGED clientResynced
        ELSE
          UNCHANGED <<clientDelivered, clientDupCount, clientSnap, clientCursorMode, clientResynced>>
     /\ UNCHANGED <<
          nextTxid, txState, outbox, minRetainedTxid, leaderSnap, persistedSnap,
          clientConnected, usedFallbackOrFailover
        >>

\* 7. Client disconnects (optionally storing v1x xmin-only cursor under xip overflow)
ClientDisconnect(useV1x) ==
  /\ clientConnected
  /\ (~useV1x \/ AllowFallback)
  /\ clientConnected' = FALSE
  /\ clientCursorMode' = IF useV1x THEN "v1x" ELSE "v1"
  /\ usedFallbackOrFailover' = usedFallbackOrFailover \/ useV1x
  /\ UNCHANGED <<
       nextTxid, txState, outbox, minRetainedTxid, leaderSnap, persistedSnap,
       brokerLog, podSnap, clientSnap, clientDelivered, clientDupCount, clientResynced
     >>

\* 8. Client reconnects and replays from Postgres (exact v1 or compact v1x, or resync_required)
ClientReconnect ==
  /\ ~clientConnected
  /\ LET cur == CurrentSnapshot IN
     /\ clientConnected' = TRUE
     /\ clientSnap' = cur
     /\ clientCursorMode' = "v1"
     /\ IF clientSnap.xmin < minRetainedTxid THEN
          /\ clientResynced' = TRUE
          /\ UNCHANGED <<clientDelivered, clientDupCount>>
        ELSE
          LET replayed ==
                IF clientCursorMode = "v1"
                THEN { t \in SnapshotDiff(clientSnap, cur) : txState[t] = "committed" }
                ELSE { t \in XminReplay(clientSnap.xmin, cur) : txState[t] = "committed" }
          IN
          /\ clientDelivered' = clientDelivered \cup replayed
          /\ clientDupCount' = clientDupCount + Cardinality(clientDelivered \cap replayed)
          /\ UNCHANGED clientResynced
     /\ UNCHANGED <<
          nextTxid, txState, outbox, minRetainedTxid, leaderSnap, persistedSnap,
          brokerLog, podSnap, usedFallbackOrFailover
        >>

\* 9. Safe xid8-range partition detach & drop:
\*    Only allowed once hi < CurrentSnapshot.xmin AND hi < persistedSnap.xmin
DropOldPartition(hi) ==
  /\ hi \in PartBounds
  /\ hi > minRetainedTxid
  /\ hi < CurrentSnapshot.xmin
  /\ hi < persistedSnap.xmin
  /\ minRetainedTxid' = hi
  /\ outbox' = { t \in outbox : t >= hi }
  /\ UNCHANGED <<
       nextTxid, txState, leaderSnap, persistedSnap, brokerLog, podSnap,
       clientConnected, clientCursorMode, clientSnap,
       clientDelivered, clientDupCount, clientResynced, usedFallbackOrFailover
     >>

\* 10. Leader crash & failover: new leader restarts from persistedSnap
LeaderFailover ==
  /\ AllowFailover
  /\ leaderSnap' = persistedSnap
  /\ usedFallbackOrFailover' = TRUE
  /\ UNCHANGED <<
       nextTxid, txState, outbox, minRetainedTxid, persistedSnap, brokerLog, podSnap,
       clientConnected, clientCursorMode, clientSnap,
       clientDelivered, clientDupCount, clientResynced
     >>

Next ==
  \/ BeginTxAndEmit
  \/ \E t \in Txids : CommitTx(t)
  \/ \E t \in Txids : AbortTx(t)
  \/ LeaderTick(TRUE)
  \/ LeaderTick(FALSE)
  \/ BrokerTrimHead
  \/ PodConsumeTick
  \/ ClientDisconnect(FALSE)
  \/ ClientDisconnect(TRUE)
  \/ ClientReconnect
  \/ \E hi \in PartBounds : DropOldPartition(hi)
  \/ LeaderFailover

Spec == Init /\ [][Next]_vars

-----------------------------------------------------------------------------
\* INVARIANTS CHECKED BY TLC

\* Safety 1: No committed row visible in the client's acknowledged snapshot
\* was ever skipped (unless the client received a resync_required reset).
NoSkippedCommittedEvent ==
  clientResynced \/
  \A t \in Txids :
    (txState[t] = "committed" /\ VisibleInSnapshot(t, clientSnap))
      => (t \in clientDelivered)

\* Safety 2: No active transaction ever has a txid below minRetainedTxid
\* (proves DETACH CONCURRENTLY never drops a partition an open tx can write to).
NoUnsafePartitionDrop ==
  \A t \in Txids :
    (txState[t] = "active") => (t >= minRetainedTxid)

\* Safety 3: Without v1x fallback or crash failover, every event is delivered at most once.
ExactOnceUnderNormalOperation ==
  (~usedFallbackOrFailover) => (clientDupCount = 0)

\* Safety 4: Aborted transactions are never delivered to clients.
NoAbortedEventDelivered ==
  \A t \in clientDelivered : txState[t] = "committed"

=============================================================================
