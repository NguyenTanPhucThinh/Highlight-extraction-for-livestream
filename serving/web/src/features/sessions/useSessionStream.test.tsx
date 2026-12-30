import { act, renderHook } from '@testing-library/react';
import { expect, it, vi } from 'vitest';
import { useSessionStream } from './useSessionStream';

it('tracks SSE lifecycle, batches channel/session/2-phase/upload/export/review events, and closes on unmount', () => {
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
    reloadSessionIds: [],
    channelsChanged: true,
    globalSync: true,
    clipCutEvents: [],
    clipEnrichedEvents: [],
    uploadEvents: [],
    exportEvents: [],
    clipReviewedEvents: [],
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
    source.dispatchEvent(
      new MessageEvent('upload.progress', {
        data: '{"upload_id":"up-1","status":"UPLOADING","bytes_received":512,"total_bytes":1024}',
      }),
    );
    source.dispatchEvent(
      new MessageEvent('export.progress', {
        data: '{"job_id":"exp-1","scope":"session","status":"BUILDING","total_clips":4,"processed_clips":2}',
      }),
    );
    source.dispatchEvent(
      new MessageEvent('export.ready', {
        data: '{"job_id":"exp-1","scope":"session","status":"READY","total_clips":4,"processed_clips":4,"download_url":"/api/v1/exports/exp-1/download"}',
      }),
    );
    source.dispatchEvent(
      new MessageEvent('clip.reviewed', {
        data: '{"clip_id":"clip-1","session_id":"s1","review_status":"APPROVED","review_note":"Strong hook"}',
      }),
    );
    vi.advanceTimersByTime(100);
  });
  expect(refresh).toHaveBeenLastCalledWith({
    sessionIds: ['s1'],
    reloadSessionIds: ['s1'],
    channelsChanged: true,
    globalSync: false,
    clipCutEvents: [{ session_id: 's1', clip_id: 'clip-1', highlight_id: 'hl-1', vlm_status: 'PENDING' }],
    clipEnrichedEvents: [
      { session_id: 's1', clip_id: 'clip-1', highlight_id: 'hl-1', vlm_status: 'READY', product_name: 'Tee' },
    ],
    uploadEvents: [{ upload_id: 'up-1', status: 'UPLOADING', bytes_received: 512, total_bytes: 1024 }],
    exportEvents: [
      { job_id: 'exp-1', scope: 'session', status: 'BUILDING', total_clips: 4, processed_clips: 2 },
      {
        job_id: 'exp-1',
        scope: 'session',
        status: 'READY',
        total_clips: 4,
        processed_clips: 4,
        download_url: '/api/v1/exports/exp-1/download',
      },
    ],
    clipReviewedEvents: [
      { clip_id: 'clip-1', session_id: 's1', review_status: 'APPROVED', review_note: 'Strong hook' },
    ],
  });

  act(() => {
    source.dispatchEvent(new MessageEvent('session.resync', { data: '{"reason":"queue_overflow"}' }));
    vi.advanceTimersByTime(100);
  });
  expect(refresh).toHaveBeenLastCalledWith({
    sessionIds: [],
    reloadSessionIds: [],
    channelsChanged: true,
    globalSync: true,
    clipCutEvents: [],
    clipEnrichedEvents: [],
    uploadEvents: [],
    exportEvents: [],
    clipReviewedEvents: [],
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

it('includes session_id in reloadSessionIds when session.clip_enriched and session.completed flush together, and leaves reloadSessionIds empty for pure enrichment/review batches', () => {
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
  const { unmount } = renderHook(() => useSessionStream(refresh));
  const [source] = connections;

  // Batch 1: pure session.clip_enriched (+ clip.reviewed) -> reloadSessionIds must be empty
  act(() => {
    source.dispatchEvent(
      new MessageEvent('session.clip_enriched', {
        data: '{"session_id":"s1","clip_id":"clip-1","highlight_id":"hl-1","vlm_status":"READY","product_name":"Tee"}',
      }),
    );
    source.dispatchEvent(
      new MessageEvent('clip.reviewed', {
        data: '{"clip_id":"clip-1","session_id":"s1","review_status":"APPROVED"}',
      }),
    );
    vi.advanceTimersByTime(100);
  });
  expect(refresh).toHaveBeenLastCalledWith(
    expect.objectContaining({
      sessionIds: ['s1'],
      reloadSessionIds: [],
    }),
  );

  // Batch 2: session.clip_enriched + session.completed in same 100ms batch -> reloadSessionIds includes s1
  act(() => {
    source.dispatchEvent(
      new MessageEvent('session.clip_enriched', {
        data: '{"session_id":"s1","clip_id":"clip-2","highlight_id":"hl-2","vlm_status":"READY","product_name":"Serum"}',
      }),
    );
    source.dispatchEvent(
      new MessageEvent('session.completed', {
        data: '{"session_id":"s1","status":"READY"}',
      }),
    );
    vi.advanceTimersByTime(100);
  });
  expect(refresh).toHaveBeenLastCalledWith(
    expect.objectContaining({
      sessionIds: ['s1'],
      reloadSessionIds: ['s1'],
      clipEnrichedEvents: [
        { session_id: 's1', clip_id: 'clip-2', highlight_id: 'hl-2', vlm_status: 'READY', product_name: 'Serum' },
      ],
    }),
  );

  unmount();
  vi.useRealTimers();
});
