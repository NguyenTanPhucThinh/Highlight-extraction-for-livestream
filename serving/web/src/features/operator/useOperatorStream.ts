import { useCallback, useEffect, useRef, useState } from 'react';
import { apiUrl } from '../../shared/api/client';
import type {
  OperatorAlertSseEvent,
  OperatorDataflowResponse,
  OperatorKafkaResponse,
  OperatorResyncSseEvent,
  TraceSpanItem,
} from '../../shared/api/types';

export type OperatorStreamConnection = 'connecting' | 'live' | 'polling';

export type OperatorBufferedEvent =
  | { type: 'trace.event'; payload: TraceSpanItem }
  | { type: 'dataflow.snapshot'; payload: OperatorDataflowResponse }
  | { type: 'kafka.lag'; payload: OperatorKafkaResponse }
  | { type: 'alert.raised'; payload: OperatorAlertSseEvent }
  | { type: 'operator.resync'; payload: OperatorResyncSseEvent };

export interface UseOperatorStreamOptions {
  enabled?: boolean;
  onTraceEvent?: (span: TraceSpanItem) => void;
  onDataflowSnapshot?: (snapshot: OperatorDataflowResponse) => void;
  onKafkaLag?: (kafka: OperatorKafkaResponse) => void;
  onAlertRaised?: (alert: OperatorAlertSseEvent) => void;
  onResync?: (resync?: OperatorResyncSseEvent) => void;
}

const STREAM_EVENTS = [
  'trace.event',
  'dataflow.snapshot',
  'kafka.lag',
  'alert.raised',
  'operator.resync',
] as const;

export function useOperatorStream(options: UseOperatorStreamOptions = {}) {
  const { enabled = true } = options;
  const [connection, setConnection] = useState<OperatorStreamConnection>('connecting');
  const [paused, setPaused] = useState(false);
  const [bufferedCount, setBufferedCount] = useState(0);

  const pausedRef = useRef(false);
  const bufferRef = useRef<OperatorBufferedEvent[]>([]);
  const callbacksRef = useRef(options);
  callbacksRef.current = options;

  const dispatchItem = useCallback((item: OperatorBufferedEvent) => {
    const cb = callbacksRef.current;
    switch (item.type) {
      case 'trace.event':
        cb.onTraceEvent?.(item.payload);
        break;
      case 'dataflow.snapshot':
        cb.onDataflowSnapshot?.(item.payload);
        break;
      case 'kafka.lag':
        cb.onKafkaLag?.(item.payload);
        break;
      case 'alert.raised':
        cb.onAlertRaised?.(item.payload);
        break;
      case 'operator.resync':
        cb.onResync?.(item.payload);
        break;
    }
  }, []);

  const applyUpdates = useCallback(() => {
    const items = bufferRef.current;
    if (items.length === 0) return;
    bufferRef.current = [];
    setBufferedCount(0);
    for (const item of items) {
      dispatchItem(item);
    }
  }, [dispatchItem]);

  const pause = useCallback(() => {
    pausedRef.current = true;
    setPaused(true);
  }, []);

  const resume = useCallback(() => {
    pausedRef.current = false;
    setPaused(false);
    applyUpdates();
  }, [applyUpdates]);

  const togglePause = useCallback(() => {
    if (pausedRef.current) {
      resume();
    } else {
      pause();
    }
  }, [pause, resume]);

  useEffect(() => {
    if (!enabled) return;

    const source = new EventSource(apiUrl('/api/v1/operator/stream'));
    let pollingTimer: number | undefined;
    let wasDisconnected = false;

    function handleEvent(event: Event) {
      if (!(event instanceof MessageEvent)) return;
      let parsed: unknown;
      try {
        parsed = JSON.parse(event.data);
      } catch {
        return;
      }
      if (!parsed || typeof parsed !== 'object') return;

      const eventName = event.type as OperatorBufferedEvent['type'];
      const item = { type: eventName, payload: parsed } as OperatorBufferedEvent;

      if (pausedRef.current) {
        bufferRef.current.push(item);
        setBufferedCount(bufferRef.current.length);
        return;
      }
      dispatchItem(item);
    }

    source.onopen = () => {
      setConnection('live');
      if (pollingTimer !== undefined) {
        window.clearInterval(pollingTimer);
        pollingTimer = undefined;
      }
      if (wasDisconnected) {
        wasDisconnected = false;
        const reconnectItem: OperatorBufferedEvent = {
          type: 'operator.resync',
          payload: { reason: 'reconnected' },
        };
        if (pausedRef.current) {
          bufferRef.current.push(reconnectItem);
          setBufferedCount(bufferRef.current.length);
        } else {
          callbacksRef.current.onResync?.(reconnectItem.payload);
        }
      }
    };

    source.onerror = () => {
      wasDisconnected = true;
      setConnection('polling');
      if (pollingTimer === undefined) {
        pollingTimer = window.setInterval(() => {
          if (!pausedRef.current) {
            callbacksRef.current.onResync?.({ reason: 'polling' });
          }
        }, 10_000);
      }
    };

    for (const eventName of STREAM_EVENTS) {
      source.addEventListener(eventName, handleEvent);
    }

    return () => {
      source.close();
      if (pollingTimer !== undefined) {
        window.clearInterval(pollingTimer);
      }
    };
  }, [dispatchItem, enabled]);

  return {
    connection,
    paused,
    bufferedCount,
    pause,
    resume,
    togglePause,
    applyUpdates,
  };
}
