import { act, renderHook } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { useJobStream } from './useJobStream';

it('tracks the connection, filters and batches job events, and closes on unmount', () => {
  vi.useFakeTimers();
  const connections: TestSource[] = [];
  class TestSource extends EventTarget {
    onopen = () => {};
    onerror = () => {};
    close = vi.fn();
    constructor(readonly url: string) { super(); connections.push(this); }
  }
  vi.stubGlobal('EventSource', TestSource);
  const refresh = vi.fn();
  const { result, unmount } = renderHook(() => useJobStream(refresh, 'tracked'));
  const [source] = connections;
  expect(source.url).toBe('/api/v1/jobs/stream');
  expect(result.current).toBe('connecting');
  act(() => { source.onopen(); vi.advanceTimersByTime(100); });
  expect(result.current).toBe('live');
  expect(refresh).toHaveBeenCalledTimes(1);
  act(() => {
    source.dispatchEvent(new MessageEvent('job.progress', { data: '{' }));
    source.dispatchEvent(new MessageEvent('job.failed', { data: '{"job_id":"other"}' }));
    vi.advanceTimersByTime(100);
  });
  expect(refresh).toHaveBeenCalledTimes(1);
  act(() => {
    for (const type of ['job.progress', 'job.clips_updated', 'job.completed']) {
      source.dispatchEvent(new MessageEvent(type, { data: '{"job_id":"tracked"}' }));
    }
    vi.advanceTimersByTime(100);
    source.onerror();
  });
  expect(refresh).toHaveBeenCalledTimes(2);
  expect(result.current).toBe('polling');
  act(() => { vi.advanceTimersByTime(5100); });
  expect(refresh).toHaveBeenCalledTimes(4);
  act(() => { source.onopen(); vi.advanceTimersByTime(6000); });
  expect(result.current).toBe('live');
  expect(refresh).toHaveBeenCalledTimes(5);
  unmount();
  expect(source.close).toHaveBeenCalledOnce();
});
