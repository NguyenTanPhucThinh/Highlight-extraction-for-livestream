import { act, renderHook } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { useSessionStream } from './useSessionStream';

it('tracks SSE lifecycle, batches channel/session/2-phase clip events, and closes on unmount', () => {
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
  const refresh = vi.fn();
  const { result, unmount } = renderHook(() => useSessionStream(refresh));
  const [source] = connections;
  expect(source.url).toBe('/api/v1/sessions/stream');
  expect(result.current).toBe('connecting');

  act(() => {
    source.onopen();
    vi.advanceTimersByTime(100);
  });
  expect(result.current).toBe('live');
  expect(refresh).toHaveBeenLastCalledWith({
    sessionIds: [],
    channelsChanged: true,
    globalSync: true,
    clipCutEvents: [],
    clipEnrichedEvents: [],
  });

  act(() => {
    source.dispatchEvent(new MessageEvent('channel.status', { data: '{"channel_id":"c1"}' }));
    source.dispatchEvent(
      new MessageEvent('session.clip_cut', {
        data: '{"session_id":"s1","clip_id":"clip-1","highlight_id":"hl-1","vlm_status":"PENDING"}',
      }),
    );
    source.dispatchEvent(
      new MessageEvent('session.clip_enriched', {
        data: '{"session_id":"s1","clip_id":"clip-1","highlight_id":"hl-1","vlm_status":"READY","product_name":"Tee"}',
      }),
    );
    vi.advanceTimersByTime(100);
  });
  expect(refresh).toHaveBeenLastCalledWith({
    sessionIds: ['s1'],
    channelsChanged: true,
    globalSync: false,
    clipCutEvents: [{ session_id: 's1', clip_id: 'clip-1', highlight_id: 'hl-1', vlm_status: 'PENDING' }],
    clipEnrichedEvents: [
      { session_id: 's1', clip_id: 'clip-1', highlight_id: 'hl-1', vlm_status: 'READY', product_name: 'Tee' },
    ],
  });

  act(() => {
    source.dispatchEvent(new MessageEvent('session.resync', { data: '{"reason":"queue_overflow"}' }));
    vi.advanceTimersByTime(100);
  });
  expect(refresh).toHaveBeenLastCalledWith({
    sessionIds: [],
    channelsChanged: true,
    globalSync: true,
    clipCutEvents: [],
    clipEnrichedEvents: [],
  });

  act(() => {
    source.onerror();
    vi.advanceTimersByTime(100);
  });
  expect(result.current).toBe('polling');
  const countAfterError = refresh.mock.calls.length;
  act(() => {
    vi.advanceTimersByTime(5100);
  });
  expect(refresh.mock.calls.length).toBeGreaterThan(countAfterError);

  unmount();
  expect(source.close).toHaveBeenCalledOnce();
  vi.useRealTimers();
});
