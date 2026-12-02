import { type SinvalSourceListeners, type SinvalSourceStatus } from '@sinval/client';
import { hashKey } from '@tanstack/react-query';
import {
  createContext,
  createElement,
  useCallback,
  useContext,
  useEffect,
  useState,
  useSyncExternalStore,
  type ReactNode,
} from 'react';
import { type SinvalQueryBridge } from './bridge.js';
import {
  SinvalCutover,
  initialCutoverState,
  type CutoverOptions,
  type CutoverState,
} from './cutover.js';

const SinvalContext = createContext<SinvalQueryBridge | null>(null);

export function SinvalProvider(props: {
  readonly bridge: SinvalQueryBridge;
  readonly children?: ReactNode;
}): ReactNode {
  return createElement(SinvalContext.Provider, { value: props.bridge }, props.children);
}

export function useSinvalBridge(): SinvalQueryBridge {
  const bridge = useContext(SinvalContext);
  if (bridge === null) {
    throw new Error('useSinval* hooks must be used inside <SinvalProvider>.');
  }
  return bridge;
}

/** The connection status of an event source, for "live" / "reconnecting" indicators. */
export function useSinvalStatus(source: {
  readonly status: SinvalSourceStatus;
  on(event: 'status', listener: SinvalSourceListeners['status']): () => void;
}): SinvalSourceStatus {
  const subscribe = useCallback((onChange: () => void) => source.on('status', onChange), [source]);
  return useSyncExternalStore(
    subscribe,
    () => source.status,
    () => source.status,
  );
}

const noopSubscribe = (): (() => void) => () => undefined;

/**
 * Keep showing a live stream until the committed result is in the query cache (ADR-007):
 *
 * ```ts
 * const { showStream } = useSinvalCutover({
 *   queryKey: ['run', runId], entityId: runId, events: ['agentRun.committed'],
 *   streamDone: stream.status !== 'streaming',
 * });
 * return showStream ? <StreamView /> : <RunView data={run.data} />;
 * ```
 */
export function useSinvalCutover(options: CutoverOptions): CutoverState {
  const bridge = useSinvalBridge();
  const [cutover, setCutover] = useState<SinvalCutover | null>(null);
  const keyHash = hashKey(options.queryKey);
  const eventsKey = options.events.join('\u0000');

  useEffect(() => {
    const controller = new SinvalCutover(bridge.queryClient, bridge, options);
    setCutover(controller);
    return () => {
      controller.dispose();
    };
    // Recreate only when the identity of what is being handed off changes.
  }, [bridge, keyHash, options.entityId, eventsKey, options.scopeKey]);

  useEffect(() => {
    cutover?.setStreamDone(options.streamDone);
  }, [cutover, options.streamDone]);

  const initial = initialCutoverState(options.streamDone);
  return useSyncExternalStore(
    cutover?.subscribe ?? noopSubscribe,
    cutover?.getSnapshot ?? (() => initial),
    cutover?.getSnapshot ?? (() => initial),
  );
}
