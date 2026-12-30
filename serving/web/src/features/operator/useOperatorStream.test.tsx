import { act, renderHook } from '@testing-library/react';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { operatorDataflow, operatorKafka, operatorSessionTrace } from '../../test/fixtures';
import { useOperatorStream } from './useOperatorStream';

describe('useOperatorStream', () => {
  afterEach(() => {
    vi.useRealTimers();
    vi.unstubAllGlobals();
    vi.restoreAllMocks();
  });

  it('tracks live SSE events, buffers all 5 event types while paused, flushes in order on applyUpdates/resume, and triggers polling on error', () => {
    vi.useFakeTimers();
    const connections: TestSource[] = [];
    class TestSource extends EventTarget {
      onopen = () => {};
      onerror = () => {};
      close = vi.fn();
      constructor(readonly url: string) {
        super();
        connections.push(this);
      }
    }
    vi.stubGlobal('EventSource', TestSource);

    const callOrder: string[] = [];
    const onTraceEvent = vi.fn(span => callOrder.push(`trace:${span.trace_id}`));
    const onDataflowSnapshot = vi.fn(df => callOrder.push(`dataflow:${df.scope}`));
    const onKafkaLag = vi.fn(k => callOrder.push(`kafka:${k.dlq_count}`));
    const onAlertRaised = vi.fn(a => callOrder.push(`alert:${a.message}`));
    const onResync = vi.fn(r => callOrder.push(`resync:${r?.reason ?? 'none'}`));

    const { result, unmount } = renderHook(() =>
      useOperatorStream({
        onTraceEvent,
        onDataflowSnapshot,
        onKafkaLag,
        onAlertRaised,
        onResync,
      }),
    );

    const [source] = connections;
    expect(source.url).toBe('/api/v1/operator/stream');
    expect(result.current.connection).toBe('connecting');
    expect(result.current.paused).toBe(false);
    expect(result.current.bufferedCount).toBe(0);

    act(() => {
      source.onopen();
    });
    expect(result.current.connection).toBe('live');

    // Live dispatch works immediately when unpaused
    act(() => {
      source.dispatchEvent(
        new MessageEvent('trace.event', { data: JSON.stringify(operatorSessionTrace.spans[0]) }),
      );
    });
    expect(onTraceEvent).toHaveBeenCalledTimes(1);
    expect(result.current.bufferedCount).toBe(0);

    // Pause stream -> incoming events must buffer without invoking callbacks
    act(() => {
      result.current.togglePause();
    });
    expect(result.current.paused).toBe(true);

    act(() => {
      source.dispatchEvent(
        new MessageEvent('trace.event', { data: JSON.stringify(operatorSessionTrace.spans[1]) }),
      );
      source.dispatchEvent(
        new MessageEvent('dataflow.snapshot', { data: JSON.stringify(operatorDataflow) }),
      );
      source.dispatchEvent(
        new MessageEvent('kafka.lag', { data: JSON.stringify(operatorKafka) }),
      );
      source.dispatchEvent(
        new MessageEvent('alert.raised', {
          data: JSON.stringify({
            severity: 'error',
            message: 'VLM timeout alert',
            timestamp: '2026-12-30T10:00:00Z',
          }),
        }),
      );
      source.dispatchEvent(
        new MessageEvent('operator.resync', { data: JSON.stringify({ reason: 'lag_exceeded' }) }),
      );
    });

    expect(result.current.bufferedCount).toBe(5);
    expect(onTraceEvent).toHaveBeenCalledTimes(1);
    expect(onDataflowSnapshot).not.toHaveBeenCalled();
    expect(onKafkaLag).not.toHaveBeenCalled();
    expect(onAlertRaised).not.toHaveBeenCalled();
    expect(onResync).not.toHaveBeenCalled();

    // Apply updates flushes buffered events in arrival order while keeping stream paused
    callOrder.length = 0;
    act(() => {
      result.current.applyUpdates();
    });
    expect(result.current.paused).toBe(true);
    expect(result.current.bufferedCount).toBe(0);
    expect(callOrder).toEqual([
      'trace:102',
      'dataflow:global',
      'kafka:1',
      'alert:VLM timeout alert',
      'resync:lag_exceeded',
    ]);

    // Buffer another event and resume -> flushes and resumes live mode
    act(() => {
      source.dispatchEvent(
        new MessageEvent('trace.event', { data: JSON.stringify(operatorSessionTrace.spans[2]) }),
      );
    });
    expect(result.current.bufferedCount).toBe(1);

    act(() => {
      result.current.togglePause();
    });
    expect(result.current.paused).toBe(false);
    expect(result.current.bufferedCount).toBe(0);
    expect(onTraceEvent).toHaveBeenLastCalledWith(operatorSessionTrace.spans[2]);

    // Error switches to polling fallback and triggers periodic resync
    act(() => {
      source.onerror();
    });
    expect(result.current.connection).toBe('polling');
    const resyncCallsBefore = onResync.mock.calls.length;
    act(() => {
      vi.advanceTimersByTime(10_100);
    });
    expect(onResync.mock.calls.length).toBeGreaterThan(resyncCallsBefore);

    unmount();
    expect(source.close).toHaveBeenCalledOnce();
  });
});
