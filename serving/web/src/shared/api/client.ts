import type {
  ChannelCreatePayload,
  ChannelSummary,
  ChannelUpdatePayload,
  Health,
  ReplayLaunchResponse,
  ReplayPayload,
  SessionDetail,
  SessionSummary,
  Telemetry,
} from './types';

declare global {
  interface Window {
    __WORKSPACE_CONFIG__?: { apiBase?: string };
  }
}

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

function jsonRequest(method: 'POST' | 'PATCH', body: object): RequestInit {
  return { method, headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body) };
}

export const api = {
  channels: (signal?: AbortSignal) => request<ChannelSummary[]>('/channels', { signal }),
  createChannel: (payload: ChannelCreatePayload) => request<ChannelSummary>('/channels', jsonRequest('POST', payload)),
  updateChannel: (channelId: string, payload: ChannelUpdatePayload) =>
    request<ChannelSummary>(`/channels/${encodeURIComponent(channelId)}`, jsonRequest('PATCH', payload)),
  deleteChannel: (channelId: string) =>
    request<{ channel_id: string; deleted: boolean }>(`/channels/${encodeURIComponent(channelId)}`, { method: 'DELETE' }),
  sessions: (signal?: AbortSignal) => request<SessionSummary[]>('/sessions', { signal }),
  session: (sessionId: string, signal?: AbortSignal) =>
    request<SessionDetail>(`/sessions/${encodeURIComponent(sessionId)}`, { signal }),
  launchReplay: (payload: ReplayPayload) => request<ReplayLaunchResponse>('/sessions/replay', jsonRequest('POST', payload)),
  stopSession: (sessionId: string) =>
    request<{ session_id: string; status: string; stopped: boolean }>(`/sessions/${encodeURIComponent(sessionId)}/stop`, { method: 'POST' }),
  deleteSession: (sessionId: string) =>
    request<{ session_id: string; deleted: boolean; deleted_objects: number }>(`/sessions/${encodeURIComponent(sessionId)}`, { method: 'DELETE' }),
  telemetry: (window: number, signal?: AbortSignal) =>
    request<Telemetry>(`/telemetry/summary?window_minutes=${window}`, { signal }),
  health: (signal?: AbortSignal) => request<Health>('/health', { signal }),
};
