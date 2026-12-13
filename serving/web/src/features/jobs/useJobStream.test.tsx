import { act, renderHook } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { useJobStream } from './useJobStream';

it('tracks the connection, reports changed job ids, batches events, and closes on unmount', () => {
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
  const { result, unmount } = renderHook(() => useJobStream(refresh));
  const [source] = connections;
  expect(source.url).toBe('/api/v1/jobs/stream');
  expect(result.current).toBe('connecting');
  act(() => { source.onopen(); vi.advanceTimersByTime(100); });
  expect(result.current).toBe('live');
  expect(refresh).toHaveBeenLastCalledWith([]);
  act(() => {
    source.dispatchEvent(new MessageEvent('job.progress', { data: '{' }));
    source.dispatchEvent(new MessageEvent('job.failed', { data: '{"job_id":"other"}' }));
    vi.advanceTimersByTime(100);
  });
  expect(refresh).toHaveBeenLastCalledWith(['other']);
  act(() => {
    for (const type of ['job.progress', 'job.clips_updated', 'job.completed']) {
      source.dispatchEvent(new MessageEvent(type, { data: '{"job_id":"tracked"}' }));
    }
    source.dispatchEvent(new MessageEvent('job.failed', { data: '{"job_id":"second"}' }));
    vi.advanceTimersByTime(100);
  });
  expect(refresh).toHaveBeenLastCalledWith(['tracked', 'second']);
  act(() => { source.onerror(); vi.advanceTimersByTime(100); });
  expect(result.current).toBe('polling');
  const afterError = refresh.mock.calls.length;
  act(() => { vi.advanceTimersByTime(5100); });
  expect(refresh.mock.calls.length).toBeGreaterThan(afterError);
  act(() => { source.onopen(); vi.advanceTimersByTime(100); });
  expect(result.current).toBe('live');
  unmount();
  expect(source.close).toHaveBeenCalledOnce();
});
