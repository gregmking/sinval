import { isSnapshotLeq, isVisibleInSnapshot, snapshotsEqual, type PgSnapshot } from '@sinval/core';

export type ModelAction =
  | { readonly type: 'begin' }
  | { readonly type: 'commit'; readonly txIndex: number }
  | { readonly type: 'abort'; readonly txIndex: number }
  | { readonly type: 'leaderTick'; readonly persistNow: boolean }
  | { readonly type: 'brokerTrimHead' }
  | { readonly type: 'podConsumeTick' }
  | { readonly type: 'clientDisconnect'; readonly useV1x: boolean }
  | { readonly type: 'clientReconnect' }
  | { readonly type: 'dropPartition' }
  | { readonly type: 'leaderFailover' };

interface BrokerEntry {
  readonly prev: PgSnapshot;
  readonly cur: PgSnapshot;
  readonly events: ReadonlySet<bigint>;
}

/**
 * Executable TypeScript mirror of `spec/sinval.tla` for property-based delivery
 * history verification with `fast-check`.
 */
export class SinvalProtocolModel {
  nextTxid = 1n;
  readonly txState = new Map<bigint, 'active' | 'committed' | 'aborted'>();
  readonly outbox = new Set<bigint>();
  minRetainedTxid = 1n;
  leaderSnap: PgSnapshot = { xmin: 1n, xmax: 1n, xip: [] };
  persistedSnap: PgSnapshot = { xmin: 1n, xmax: 1n, xip: [] };
  readonly brokerLog: BrokerEntry[] = [];
  podSnap: PgSnapshot = { xmin: 1n, xmax: 1n, xip: [] };
  clientConnected = true;
  clientCursorMode: 'v1' | 'v1x' = 'v1';
  clientSnap: PgSnapshot = { xmin: 1n, xmax: 1n, xip: [] };
  readonly clientDelivered = new Set<bigint>();
  clientDupCount = 0;
  clientResynced = false;
  usedFallbackOrFailover = false;

  constructor(private readonly partSpan = 2n) {}

  currentSnapshot(): PgSnapshot {
    const active: bigint[] = [];
    for (const [txid, st] of this.txState) {
      if (st === 'active') {
        active.push(txid);
      }
    }
    active.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    const xmin = active.length === 0 ? this.nextTxid : active[0]!;
    return { xmin, xmax: this.nextTxid, xip: active };
  }

  private snapshotDiff(prev: PgSnapshot, cur: PgSnapshot): Set<bigint> {
    const result = new Set<bigint>();
    for (const txid of this.outbox) {
      if (
        this.txState.get(txid) === 'committed' &&
        txid >= prev.xmin &&
        txid < cur.xmax &&
        !isVisibleInSnapshot(txid, prev) &&
        isVisibleInSnapshot(txid, cur)
      ) {
        result.add(txid);
      }
    }
    return result;
  }

  private xminReplay(xminVal: bigint, cur: PgSnapshot): Set<bigint> {
    const result = new Set<bigint>();
    for (const txid of this.outbox) {
      if (
        this.txState.get(txid) === 'committed' &&
        txid >= xminVal &&
        txid < cur.xmax &&
        isVisibleInSnapshot(txid, cur)
      ) {
        result.add(txid);
      }
    }
    return result;
  }

  private activeTxidsSorted(): bigint[] {
    const active: bigint[] = [];
    for (const [txid, st] of this.txState) {
      if (st === 'active') {
        active.push(txid);
      }
    }
    active.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    return active;
  }

  step(action: ModelAction): void {
    switch (action.type) {
      case 'begin': {
        const t = this.nextTxid;
        this.nextTxid += 1n;
        this.txState.set(t, 'active');
        this.outbox.add(t);
        break;
      }
      case 'commit': {
        const active = this.activeTxidsSorted();
        if (active.length === 0) break;
        const target = active[action.txIndex % active.length]!;
        this.txState.set(target, 'committed');
        break;
      }
      case 'abort': {
        const active = this.activeTxidsSorted();
        if (active.length === 0) break;
        const target = active[action.txIndex % active.length]!;
        this.txState.set(target, 'aborted');
        this.outbox.delete(target);
        break;
      }
      case 'leaderTick': {
        const cur = this.currentSnapshot();
        if (snapshotsEqual(this.leaderSnap, cur)) break;
        const diff = this.snapshotDiff(this.leaderSnap, cur);
        this.brokerLog.push({ prev: this.leaderSnap, cur, events: diff });
        this.leaderSnap = cur;
        if (action.persistNow) {
          this.persistedSnap = cur;
        }
        break;
      }
      case 'brokerTrimHead': {
        if (this.brokerLog.length > 1) {
          this.brokerLog.shift();
        }
        break;
      }
      case 'podConsumeTick': {
        const entry = this.brokerLog.shift();
        if (!entry) break;
        const gapDetected = !snapshotsEqual(entry.prev, this.podSnap);
        const cur = entry.cur;
        const needsResync = gapDetected && this.podSnap.xmin < this.minRetainedTxid;
        const recovered = !gapDetected
          ? entry.events
          : needsResync
            ? new Set<bigint>()
            : this.snapshotDiff(this.podSnap, cur);
        this.podSnap = cur;

        if (this.clientConnected) {
          const clientAlreadyCoversCur = isSnapshotLeq(cur, this.clientSnap);
          if (needsResync) {
            this.clientResynced = true;
            if (!clientAlreadyCoversCur) {
              this.clientSnap = cur;
            }
            this.clientCursorMode = 'v1';
          } else if (!clientAlreadyCoversCur) {
            for (const t of recovered) {
              if (!isVisibleInSnapshot(t, this.clientSnap)) {
                if (this.clientDelivered.has(t)) {
                  this.clientDupCount += 1;
                }
                this.clientDelivered.add(t);
              }
            }
            this.clientSnap = cur;
            this.clientCursorMode = 'v1';
          }
        }
        break;
      }
      case 'clientDisconnect': {
        if (!this.clientConnected) break;
        this.clientConnected = false;
        this.clientCursorMode = action.useV1x ? 'v1x' : 'v1';
        if (action.useV1x) {
          this.usedFallbackOrFailover = true;
        }
        break;
      }
      case 'clientReconnect': {
        if (this.clientConnected) break;
        const cur = this.currentSnapshot();
        this.clientConnected = true;
        if (this.clientSnap.xmin < this.minRetainedTxid) {
          this.clientResynced = true;
        } else {
          const replayed =
            this.clientCursorMode === 'v1'
              ? this.snapshotDiff(this.clientSnap, cur)
              : this.xminReplay(this.clientSnap.xmin, cur);
          for (const t of replayed) {
            if (this.clientDelivered.has(t)) {
              this.clientDupCount += 1;
            }
            this.clientDelivered.add(t);
          }
        }
        this.clientSnap = cur;
        this.clientCursorMode = 'v1';
        break;
      }
      case 'dropPartition': {
        const cur = this.currentSnapshot();
        const candidateHi = this.minRetainedTxid + this.partSpan;
        if (candidateHi < cur.xmin && candidateHi < this.persistedSnap.xmin) {
          this.minRetainedTxid = candidateHi;
          for (const t of [...this.outbox]) {
            if (t < candidateHi) {
              this.outbox.delete(t);
            }
          }
        }
        break;
      }
      case 'leaderFailover': {
        this.leaderSnap = this.persistedSnap;
        this.usedFallbackOrFailover = true;
        break;
      }
    }
  }

  assertInvariants(): void {
    // 1. NoSkippedCommittedEvent
    if (!this.clientResynced) {
      for (const [txid, st] of this.txState) {
        if (st === 'committed' && isVisibleInSnapshot(txid, this.clientSnap)) {
          if (!this.clientDelivered.has(txid)) {
            throw new Error(
              `Invariant violation (NoSkippedCommittedEvent): committed txid ${txid} visible in clientSnap but missing from clientDelivered.`,
            );
          }
        }
      }
    }

    // 2. NoUnsafePartitionDrop
    for (const [txid, st] of this.txState) {
      if (st === 'active' && txid < this.minRetainedTxid) {
        throw new Error(
          `Invariant violation (NoUnsafePartitionDrop): active txid ${txid} < minRetainedTxid ${this.minRetainedTxid}.`,
        );
      }
    }

    // 3. ExactOnceUnderNormalOperation
    if (!this.usedFallbackOrFailover && this.clientDupCount > 0) {
      throw new Error(
        `Invariant violation (ExactOnceUnderNormalOperation): clientDupCount=${this.clientDupCount} without fallback/failover.`,
      );
    }

    // 4. NoAbortedEventDelivered
    for (const txid of this.clientDelivered) {
      if (this.txState.get(txid) !== 'committed') {
        throw new Error(
          `Invariant violation (NoAbortedEventDelivered): delivered txid ${txid} has state ${String(this.txState.get(txid))}.`,
        );
      }
    }
  }
}
