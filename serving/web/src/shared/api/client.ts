import type { Health, JobDetail, JobSummary, Telemetry, UploadInstructions } from './types';

declare global { interface Window { __WORKSPACE_CONFIG__?: { apiBase?: string } } }

export function apiUrl(path: string) {
  const base = window.__WORKSPACE_CONFIG__?.apiBase || import.meta.env.VITE_API_BASE_URL || '';
  return `${base.replace(/\/+$/, '')}${path}`;
}

export function errorMessage(error: unknown) {
  return error instanceof Error ? error.message : 'The request could not be completed.';
}

async function request<Result>(path: string, options?: RequestInit): Promise<Result> {
  const response = await fetch(apiUrl(`/api/v1${path}`), options);
  if (!response.ok) {
    const problem: { detail?: unknown } | null = await response.json().catch(() => null);
    throw new Error(typeof problem?.detail === 'string' ? problem.detail : `Request failed (${response.status}).`);
  }
  return response.json();
}

function post(body: object): RequestInit {
  return { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) };
}

export const api = {
  jobs: (signal?: AbortSignal) => request<JobSummary[]>('/jobs', { signal }),
  job: (jobId: string, signal?: AbortSignal) => request<JobDetail>(`/jobs/${encodeURIComponent(jobId)}`, { signal }),
  deleteJob: (jobId: string) => request<{ deleted: boolean }>(`/jobs/${encodeURIComponent(jobId)}`, { method: 'DELETE' }),
  initUpload: (file: File) => request<UploadInstructions>('/uploads/init', post({
    source_filename: file.name, content_type: 'video/mp4', file_size_bytes: file.size,
  })),
  completeUpload: (jobId: string, filename: string) => request(`/uploads/${encodeURIComponent(jobId)}/complete`, post({ source_filename: filename })),
  telemetry: (window: number, signal?: AbortSignal) => request<Telemetry>(`/telemetry/summary?window_minutes=${window}`, { signal }),
  health: (signal?: AbortSignal) => request<Health>('/health', { signal }),
};

export function putUpload(instructions: UploadInstructions, file: File, onProgress: (value: number) => void) {
  return new Promise<void>((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open(instructions.method, instructions.upload_url);
    for (const [name, value] of Object.entries(instructions.required_headers)) xhr.setRequestHeader(name, value);
    xhr.upload.onprogress = event => {
      if (event.lengthComputable && event.total > 0) onProgress(Math.round(event.loaded / event.total * 100));
    };
    xhr.onload = () => xhr.status >= 200 && xhr.status < 300 ? resolve() : reject(new Error(`Upload failed (${xhr.status}).`));
    xhr.onerror = xhr.onabort = xhr.ontimeout = () => reject(new Error('The storage upload was interrupted.'));
    xhr.send(file);
  });
}
