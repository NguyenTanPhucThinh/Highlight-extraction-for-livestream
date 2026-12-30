import { describe, expect, it, vi } from 'vitest';
import { api } from './client';

describe('API client', () => {
  it('uses the runtime base URL for channels, replay, stop, and delete', async () => {
    window.__WORKSPACE_CONFIG__ = { apiBase: 'https://api.example/' };
    const fetch = vi.fn(() => Promise.resolve(Response.json({ session_id: 's1' })));
    vi.stubGlobal('fetch', fetch);

    await api.createChannel({ unique_id: '@shop_live', poll_interval_sec: 15 });
    expect(fetch).toHaveBeenCalledWith('https://api.example/api/v1/channels', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ unique_id: '@shop_live', poll_interval_sec: 15 }),
    });

    await api.updateChannel('c1', { enabled: false });
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/channels/c1', {
      method: 'PATCH',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ enabled: false }),
    });

    await api.launchReplay({ source_path: 'demo_fixture', speed: '4x' });
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/sessions/replay', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ source_path: 'demo_fixture', speed: '4x' }),
    });

    await api.stopSession('s1');
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/sessions/s1/stop', { method: 'POST' });
  });

  it('supports Phase 2-4 bulk channels, settings, chunked uploads, exports, library, progress, and clip review', async () => {
    window.__WORKSPACE_CONFIG__ = { apiBase: 'https://api.example/' };
    const fetch = vi.fn(() => Promise.resolve(Response.json({ ok: true, part_bytes: 4 })));
    vi.stubGlobal('fetch', fetch);

    await api.bulkAddChannels({ items: [{ unique_id: '@shop_a' }], on_conflict: 'skip' });
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/channels/bulk', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ items: [{ unique_id: '@shop_a' }], on_conflict: 'skip' }),
    });

    await api.getCollectorSettings();
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/settings/collector', { signal: undefined });

    await api.updateCollectorSettings({ max_concurrent_recordings: 4 });
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/settings/collector', {
      method: 'PATCH',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ max_concurrent_recordings: 4 }),
    });

    await api.initUpload({
      channel_id: null,
      total_bytes: 1024,
      chunk_size_bytes: 512,
      files: { video_filename: 'live.mp4' },
    });
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/uploads/init', expect.objectContaining({ method: 'POST' }));

    const controller = new AbortController();
    const onProgress = vi.fn();
    const chunk = new Blob([new Uint8Array([1, 2, 3, 4])]);
    await api.uploadPart('up-1', 2, 'video', chunk, { signal: controller.signal, onProgress });
    expect(fetch).toHaveBeenLastCalledWith(
      'https://api.example/api/v1/uploads/up-1/parts/2?file_role=video',
      expect.objectContaining({
        method: 'PUT',
        headers: { 'Content-Type': 'application/octet-stream' },
        body: chunk,
        signal: controller.signal,
      }),
    );
    expect(onProgress).toHaveBeenCalledWith(0, 4);
    expect(onProgress).toHaveBeenLastCalledWith(4, 4);

    await api.getUploadStatus('up-1');
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/uploads/up-1', { signal: undefined });

    await api.completeUpload('up-1');
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/uploads/up-1/complete', { method: 'POST' });

    await api.abortUpload('up-1');
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/uploads/up-1', { method: 'DELETE' });

    await api.createExportJob({ scope: 'session', session_id: 's1', include_thumbnails: true, include_rejected: false });
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/exports', expect.objectContaining({ method: 'POST' }));

    await api.listExportJobs({ status: 'READY', limit: 20 });
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/exports?status=READY&limit=20', { signal: undefined });

    await api.getExportJob('job-1');
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/exports/job-1', { signal: undefined });

    expect(api.getExportDownloadUrl('job-1')).toBe('https://api.example/api/v1/exports/job-1/download');

    await api.deleteExportJob('job-1');
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/exports/job-1', { method: 'DELETE' });

    await api.getLibraryChannels();
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/library/channels', { signal: undefined });

    await api.getLibraryChannelSessions('unassigned', { limit: 10, offset: 5 });
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/library/channels/unassigned/sessions?limit=10&offset=5', {
      signal: undefined,
    });

    await api.searchLibraryClips({ q: 'cotton', review_status: 'APPROVED', sort: 'confidence', limit: 25 });
    expect(fetch).toHaveBeenLastCalledWith(
      'https://api.example/api/v1/library/clips?q=cotton&review_status=APPROVED&sort=confidence&limit=25',
      { signal: undefined },
    );

    await api.getSessionProgress('s1');
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/sessions/s1/progress', { signal: undefined });

    await api.reviewClip('clip-1', { review_status: 'APPROVED', review_note: 'Great offer' });
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/clips/clip-1/review', {
      method: 'PATCH',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ review_status: 'APPROVED', review_note: 'Great offer' }),
    });

    await api.retryClipVlm('clip-1');
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/clips/clip-1/retry-vlm', { method: 'POST' });

    await api.getOperatorDataflow({ session_id: 's1', window_minutes: 15 });
    expect(fetch).toHaveBeenLastCalledWith(
      'https://api.example/api/v1/operator/dataflow?session_id=s1&window_minutes=15',
      { signal: undefined },
    );

    await api.getOperatorSessionTrace('s1', {
      entity_type: 'clip',
      entity_id: 'clip-1',
      only_slow_or_failed: true,
      q: 'timeout',
    });
    expect(fetch).toHaveBeenLastCalledWith(
      'https://api.example/api/v1/operator/sessions/s1/trace?entity_type=clip&entity_id=clip-1&only_slow_or_failed=true&q=timeout',
      { signal: undefined },
    );

    await api.getOperatorKafka();
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/operator/kafka', { signal: undefined });

    await api.getOperatorServices();
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/operator/services', { signal: undefined });

    await api.getOperatorLogs({ level: 'error', service: 'vlm-worker', session_id: 's1', limit: 50, offset: 30 });
    expect(fetch).toHaveBeenLastCalledWith(
      'https://api.example/api/v1/operator/logs?level=error&service=vlm-worker&session_id=s1&limit=50&offset=30',
      { signal: undefined },
    );

    await api.getOperatorSessionTraceSummary('s1');
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/operator/sessions/s1/trace/summary', {
      signal: undefined,
    });

    await api.getOperatorHighlightLineage('s1', 'clip-1', { segment_offset: 10, segment_limit: 10 });
    expect(fetch).toHaveBeenLastCalledWith(
      'https://api.example/api/v1/operator/sessions/s1/highlights/clip-1/lineage?segment_offset=10&segment_limit=10',
      { signal: undefined },
    );

    await api.listSessions({ status: 'READY', limit: 21, offset: 20 });
    expect(fetch).toHaveBeenLastCalledWith(
      'https://api.example/api/v1/sessions?status=READY&limit=21&offset=20',
      { signal: undefined },
    );

    await api.sessions({ limit: 21, offset: 0 });
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/sessions?limit=21&offset=0', {
      signal: undefined,
    });

    await api.retryOperatorTarget({ target_type: 'clip_vlm', target_id: 'clip-1', session_id: 's1' });
    expect(fetch).toHaveBeenLastCalledWith('https://api.example/api/v1/operator/retry', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ target_type: 'clip_vlm', target_id: 'clip-1', session_id: 's1' }),
    });
  });

  it('preserves cancellation and reports API or non-JSON errors', async () => {
    window.__WORKSPACE_CONFIG__ = undefined;
    const fetch = vi
      .fn()
      .mockResolvedValueOnce(Response.json({ detail: 'Session not found.' }, { status: 404 }))
      .mockResolvedValueOnce(new Response('not JSON', { status: 503 }));
    vi.stubGlobal('fetch', fetch);
    const { signal } = new AbortController();
    await expect(api.session('missing/id', signal)).rejects.toThrow('Session not found.');
    expect(fetch).toHaveBeenCalledWith('/api/v1/sessions/missing%2Fid', { signal });
    await expect(api.sessions()).rejects.toThrow('Request failed (503).');
  });
});
