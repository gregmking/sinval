export {
  assertNonBypassRlsRole,
  fromDrizzle,
  withTenantTransaction,
  type QueryExecutor,
  type TenantTxOptions,
} from './executor.js';

export {
  DEFAULT_AHEAD_PARTITIONS,
  DEFAULT_TXID_SPAN,
  assertValidIdent,
  ensurePartitionHeadroom,
  ensureSinvalSchema,
  listOutboxPartitions,
  pruneExpiredPartitions,
  type OutboxPartitionInfo,
  type PartitionHeadroomResult,
  type PrunePartitionsOptions,
  type PrunePartitionsResult,
  type SinvalSchemaOptions,
} from './schema.js';

export {
  DEFAULT_NOTIFY_CHANNEL,
  emitHint,
  emitRevocation,
  type EmitOptions,
  type EmitResult,
  type SinvalWakeupMode,
} from './emit.js';

export {
  getCurrentSnapshot,
  readSnapshotDiff,
  readXminReplay,
  replayFromCursor,
  type CursorReplayResult,
  type ReplayFilter,
} from './snapshot-queries.js';

export { SinvalPgRelay, type SinvalPgRelayOptions, type SinvalTick } from './relay.js';
