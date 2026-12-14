import { describe, expect, it, vi } from 'vitest';
import { api, putUpload } from './client';

describe('API client', () => {
  it('uses the runtime base URL and sends only upload metadata', async () => {
    window.__WORKSPACE_CONFIG__ = { apiBase: 'https://api.example/' };
    const fetch = vi.fn().mockResolvedValue(Response.json({ job_id: 'job' }));
    vi.stubGlobal('fetch', fetch);
    await api.initUpload(new File(['test'], 'demo.mp4', { type: 'video/mp4' }));
    expect(fetch).toHaveBeenCalledWith('https://api.example/api/v1/uploads/init', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ source_filename: 'demo.mp4', content_type: 'video/mp4', file_size_bytes: 4 }),
    });
  });

  it('preserves cancellation and reports API or non-JSON errors', async () => {
    const fetch = vi.fn()
      .mockResolvedValueOnce(Response.json({ detail: 'Recording not found.' }, { status: 404 }))
      .mockResolvedValueOnce(new Response('not JSON', { status: 503 }));
    vi.stubGlobal('fetch', fetch);
    const { signal } = new AbortController();
    await expect(api.job('missing/id', signal)).rejects.toThrow('Recording not found.');
    expect(fetch).toHaveBeenCalledWith('/api/v1/jobs/missing%2Fid', { signal });
    await expect(api.jobs()).rejects.toThrow('Request failed (503).');
  });

  it('puts the original file with exactly the presigned headers and reports progress', async () => {
    const file = new File(['test'], 'demo.mp4');
    const progress = vi.fn();
    const xhr = {
      open: vi.fn(), setRequestHeader: vi.fn(), send: vi.fn(), status: 200,
      upload: { onprogress: vi.fn<(event: ProgressEvent) => void>() }, onload: vi.fn(),
    };
    vi.stubGlobal('XMLHttpRequest', class { constructor() { return xhr; } });
    const request = putUpload({ job_id: 'job', method: 'PUT', upload_url: 'https://storage.example/object',
      required_headers: { 'Content-Type': 'video/mp4', 'If-None-Match': '*' } }, file, progress);
    expect(xhr.open).toHaveBeenCalledWith('PUT', 'https://storage.example/object');
    expect(xhr.setRequestHeader.mock.calls).toEqual([['Content-Type', 'video/mp4'], ['If-None-Match', '*']]);
    expect(xhr.send).toHaveBeenCalledWith(file);
    xhr.upload.onprogress(new ProgressEvent('progress', { lengthComputable: true, loaded: 3, total: 4 }));
    expect(progress).toHaveBeenCalledWith(75);
    xhr.onload();
    await expect(request).resolves.toBeUndefined();
  });
});
