export {
  assertNonBypassRlsRole,
  fromDrizzle,
  withTenantTransaction,
  type QueryExecutor,
  type TenantTxOptions,
} from './executor.js';

export {
  DEFAULT_AHEAD_PARTITIONS,
  DEFAULT_LOCK_TIMEOUT_MS,
  DEFAULT_STATEMENT_TIMEOUT_MS,
  DEFAULT_TXID_SPAN,
  assertValidIdent,
  contiguousRunway,
  ensurePartitionHeadroom,
  isPgTimeoutError,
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
  DEFAULT_PAGE_SIZE,
  getCurrentSnapshot,
  iterateDiff,
  readDiffPage,
  readMinRetainedTxid,
  readSnapshotDiff,
  readXminReplay,
  replayFromCursor,
  streamReplayFromCursor,
  type CursorReplayResult,
  type DiffPosition,
  type PageOptions,
  type DiffRowKind,
  type ReplayFilter,
  type ReplayStep,
} from './snapshot-queries.js';

export {
  SinvalPgRelay,
  streamTick,
  type StreamTickOptions,
  type SinvalPgRelayOptions,
  type SinvalRelayEvent,
  type SinvalTick,
} from './relay.js';

export { readSinvalEpoch, type SinvalEpochResult } from './epoch.js';

export { ensureSinvalFunctions, sinvalFunctionsSql } from './sql-functions.js';

export {
  contractRows,
  scopeParamNames,
  syncSinvalContract,
  type SinvalContractRows,
  type SinvalContractSyncResult,
} from './contract-sync.js';

/** The `sinval` CLI's entry point (`sinval schema ensure`, `sinval contract sync`), for tests and scripts. */
export { main as runSinvalCli } from './cli.js';
