import { compareSnapshots, decodeEpoch, type PgSnapshot } from '@sinvaljs/core';

/**
 * - `accept`: apply the data and record its epoch.
 * - `stale`: the cache already holds strictly newer data; drop the incoming data.
 * - `concurrent`: each side reflects a transaction the other does not. Keep the cache as it is and
 *   refetch: a read that starts now sees both.
 */
export type FenceDecision = 'accept' | 'stale' | 'concurrent';

/** Parse an `X-Sinval-Epoch` value; anything missing or malformed means "unfenced" (null). */
export function parseEpoch(raw: string | null | undefined): PgSnapshot | null {
  if (raw === null || raw === undefined || raw === '') {
    return null;
  }
  try {
    return decodeEpoch(raw);
  } catch {
    return null;
  }
}

/**
 * Per-key record of the epoch of the data currently cached under that key (ADR-005).
 *
 * The cached epoch only ever moves forward: it is replaced only by an equal or newer epoch, or
 * cleared by unfenced data. So as long as epochs are exact (`readSinvalEpoch`), cached data never
 * regresses to a strictly older database state, whatever order responses arrive in.
 */
export class EpochFence<K = string> {
  private readonly epochs = new Map<K, PgSnapshot>();

  decide(key: K, incoming: PgSnapshot | null): FenceDecision {
    if (incoming === null) {
      return 'accept';
    }
    const current = this.epochs.get(key);
    if (current === undefined) {
      return 'accept';
    }
    switch (compareSnapshots(incoming, current)) {
      case 'equal':
      case 'newer':
        return 'accept';
      case 'older':
        return 'stale';
      case 'concurrent':
        return 'concurrent';
    }
  }

  /** Record that data with `epoch` was applied under `key` (null: unfenced data, forget the epoch). */
  record(key: K, epoch: PgSnapshot | null): void {
    if (epoch === null) {
      this.epochs.delete(key);
    } else {
      this.epochs.set(key, epoch);
    }
  }

  /** `decide` then `record` when accepted. */
  offer(key: K, incoming: PgSnapshot | null): FenceDecision {
    const decision = this.decide(key, incoming);
    if (decision === 'accept') {
      this.record(key, incoming);
    }
    return decision;
  }

  get(key: K): PgSnapshot | undefined {
    return this.epochs.get(key);
  }

  delete(key: K): void {
    this.epochs.delete(key);
  }

  clear(): void {
    this.epochs.clear();
  }
}
