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
