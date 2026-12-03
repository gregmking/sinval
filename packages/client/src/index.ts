export {
  SinvalEventSource,
  SinvalSourceError,
  type OnlineSource,
  type SinvalEventSourceOptions,
  type SinvalOpenEvent,
  type SinvalResyncEvent,
  type SinvalSourceErrorKind,
  type SinvalSourceListeners,
  type SinvalSourceStatus,
  type VisibilitySource,
} from './event-source.js';
export { InvalidationCoalescer, type CoalescerOptions } from './coalescer.js';
export { EpochFence, parseEpoch, type FenceDecision } from './epoch-fence.js';
export { DecorrelatedJitterBackoff, defaultTiming, type SinvalTiming } from './timing.js';
export {
  EpochGuard,
  SinvalInvalidationBatch,
  SinvalInvalidator,
  matchesDeps,
  type EpochGuardOptions,
  type SinvalDeps,
  type SinvalFreshConnect,
  type SinvalInvalidatorOptions,
  type SinvalSignalSource,
} from './invalidator.js';
