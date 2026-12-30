import type {
  BulkChannelsPayload,
  BulkChannelsResponse,
  ChannelCreatePayload,
  ChannelSummary,
  ChannelUpdatePayload,
  ClipRetryVlmResponse,
  ClipReviewPayload,
  ClipReviewResponse,
  CollectorSettings,
  CollectorSettingsUpdatePayload,
  ExportCreatePayload,
  ExportDeleteResponse,
  ExportJobSummary,
  ExportStatus,
  Health,
  HighlightLineageResponse,
  LibraryChannelSummary,
  LibraryClipsPage,
  LibraryClipsQuery,
  LibrarySessionSummary,
  OperatorDataflowQuery,
  OperatorDataflowResponse,
  OperatorKafkaResponse,
  OperatorLogsQuery,
  OperatorLogsResponse,
  OperatorRetryRequest,
  OperatorRetryResponse,
  OperatorServicesResponse,
  OperatorTraceQuery,
  ReplayLaunchResponse,
  ReplayPayload,
  SessionDetail,
  SessionProgressResponse,
  SessionsListQuery,
  SessionSummary,
  SessionTraceResponse,
  SessionTraceSummaryResponse,
  Telemetry,
  UploadAbortResponse,
  UploadCompleteResponse,
  UploadFileRole,
  UploadInitPayload,
  UploadInitResponse,
  UploadPartResponse,
  UploadStatusResponse,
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

function buildQueryString(params: Record<string, string | number | boolean | undefined | null>): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== null && value !== '') {
      search.set(key, String(value));
    }
  }
  const encoded = search.toString();
  return encoded ? `?${encoded}` : '';
}

export const api = {
  channels: (signal?: AbortSignal) => request<ChannelSummary[]>('/channels', { signal }),
  createChannel: (payload: ChannelCreatePayload) => request<ChannelSummary>('/channels', jsonRequest('POST', payload)),
  bulkAddChannels: (payload: BulkChannelsPayload) =>
    request<BulkChannelsResponse>('/channels/bulk', jsonRequest('POST', payload)),
  updateChannel: (channelId: string, payload: ChannelUpdatePayload) =>
    request<ChannelSummary>(`/channels/${encodeURIComponent(channelId)}`, jsonRequest('PATCH', payload)),
  deleteChannel: (channelId: string) =>
    request<{ channel_id: string; deleted: boolean }>(`/channels/${encodeURIComponent(channelId)}`, {
      method: 'DELETE',
    }),
  getCollectorSettings: (signal?: AbortSignal) => request<CollectorSettings>('/settings/collector', { signal }),
  updateCollectorSettings: (payload: CollectorSettingsUpdatePayload) =>
    request<CollectorSettings>('/settings/collector', jsonRequest('PATCH', payload)),
  listSessions: (query?: SessionsListQuery, signal?: AbortSignal) => {
    const qs = buildQueryString({
      status: query?.status,
      limit: query?.limit,
      offset: query?.offset,
    });
    return request<SessionSummary[]>(`/sessions${qs}`, { signal });
  },
  sessions: (queryOrSignal?: SessionsListQuery | AbortSignal, signal?: AbortSignal) => {
    if (queryOrSignal && typeof queryOrSignal === 'object' && 'aborted' in queryOrSignal) {
      return request<SessionSummary[]>('/sessions', { signal: queryOrSignal });
    }
    const qs = buildQueryString({
      status: queryOrSignal?.status,
      limit: queryOrSignal?.limit,
      offset: queryOrSignal?.offset,
    });
    return request<SessionSummary[]>(`/sessions${qs}`, { signal });
  },
  session: (sessionId: string, signal?: AbortSignal) =>
    request<SessionDetail>(`/sessions/${encodeURIComponent(sessionId)}`, { signal }),
  getSessionProgress: (sessionId: string, signal?: AbortSignal) =>
    request<SessionProgressResponse>(`/sessions/${encodeURIComponent(sessionId)}/progress`, { signal }),
  launchReplay: (payload: ReplayPayload) => request<ReplayLaunchResponse>('/sessions/replay', jsonRequest('POST', payload)),
  stopSession: (sessionId: string) =>
    request<{ session_id: string; status: string; stopped: boolean }>(
      `/sessions/${encodeURIComponent(sessionId)}/stop`,
      { method: 'POST' },
    ),
  deleteSession: (sessionId: string) =>
    request<{ session_id: string; deleted: boolean; deleted_objects: number }>(
      `/sessions/${encodeURIComponent(sessionId)}`,
      { method: 'DELETE' },
    ),
  initUpload: (payload: UploadInitPayload) =>
    request<UploadInitResponse>('/uploads/init', jsonRequest('POST', payload)),
  uploadPart: async (
    uploadId: string,
    partNumber: number,
    fileRole: UploadFileRole,
    body: Blob | ArrayBuffer,
    options?: { signal?: AbortSignal; onProgress?: (loaded: number, total: number) => void },
  ): Promise<UploadPartResponse> => {
    const total = body instanceof Blob ? body.size : body.byteLength;
    options?.onProgress?.(0, total);
    const result = await request<UploadPartResponse>(
      `/uploads/${encodeURIComponent(uploadId)}/parts/${partNumber}?file_role=${encodeURIComponent(fileRole)}`,
      {
        method: 'PUT',
        headers: { 'Content-Type': 'application/octet-stream' },
        body,
        signal: options?.signal,
      },
    );
    options?.onProgress?.(result.part_bytes ?? total, total);
    return result;
  },
  getUploadStatus: (uploadId: string, signal?: AbortSignal) =>
    request<UploadStatusResponse>(`/uploads/${encodeURIComponent(uploadId)}`, { signal }),
  completeUpload: (uploadId: string) =>
    request<UploadCompleteResponse>(`/uploads/${encodeURIComponent(uploadId)}/complete`, { method: 'POST' }),
  abortUpload: (uploadId: string) =>
    request<UploadAbortResponse>(`/uploads/${encodeURIComponent(uploadId)}`, { method: 'DELETE' }),
  createExportJob: (payload: ExportCreatePayload) =>
    request<ExportJobSummary>('/exports', jsonRequest('POST', payload)),
  listExportJobs: (params?: { status?: ExportStatus; limit?: number }, signal?: AbortSignal) => {
    const qs = buildQueryString({ status: params?.status, limit: params?.limit });
    return request<ExportJobSummary[]>(`/exports${qs}`, { signal });
  },
  getExportJob: (jobId: string, signal?: AbortSignal) =>
    request<ExportJobSummary>(`/exports/${encodeURIComponent(jobId)}`, { signal }),
  getExportDownloadUrl: (jobId: string) => apiUrl(`/api/v1/exports/${encodeURIComponent(jobId)}/download`),
  deleteExportJob: (jobId: string) =>
    request<ExportDeleteResponse>(`/exports/${encodeURIComponent(jobId)}`, { method: 'DELETE' }),
  getLibraryChannels: (signal?: AbortSignal) => request<LibraryChannelSummary[]>('/library/channels', { signal }),
  getLibraryChannelSessions: (
    channelId: string,
    params?: { limit?: number; offset?: number },
    signal?: AbortSignal,
  ) => {
    const qs = buildQueryString({ limit: params?.limit, offset: params?.offset });
    return request<LibrarySessionSummary[]>(`/library/channels/${encodeURIComponent(channelId)}/sessions${qs}`, {
      signal,
    });
  },
  searchLibraryClips: (query: LibraryClipsQuery, signal?: AbortSignal) => {
    const qs = buildQueryString({
      channel_id: query.channel_id,
      session_id: query.session_id,
      q: query.q,
      review_status: query.review_status,
      vlm_status: query.vlm_status,
      highlight_type: query.highlight_type,
      min_confidence: query.min_confidence,
      date_from: query.date_from,
      date_to: query.date_to,
      sort: query.sort,
      limit: query.limit,
      offset: query.offset,
    });
    return request<LibraryClipsPage>(`/library/clips${qs}`, { signal });
  },
  reviewClip: (clipId: string, payload: ClipReviewPayload) =>
    request<ClipReviewResponse>(`/clips/${encodeURIComponent(clipId)}/review`, jsonRequest('PATCH', payload)),
  retryClipVlm: (clipId: string) =>
    request<ClipRetryVlmResponse>(`/clips/${encodeURIComponent(clipId)}/retry-vlm`, { method: 'POST' }),
  telemetry: (window: number, signal?: AbortSignal) =>
    request<Telemetry>(`/telemetry/summary?window_minutes=${window}`, { signal }),
  health: (signal?: AbortSignal) => request<Health>('/health', { signal }),
  getOperatorDataflow: (query?: OperatorDataflowQuery, signal?: AbortSignal) => {
    const qs = buildQueryString({
      session_id: query?.session_id,
      window_minutes: query?.window_minutes,
    });
    return request<OperatorDataflowResponse>(`/operator/dataflow${qs}`, { signal });
  },
  getOperatorSessionTrace: (sessionId: string, query?: OperatorTraceQuery, signal?: AbortSignal) => {
    const qs = buildQueryString({
      entity_type: query?.entity_type,
      entity_id: query?.entity_id,
      stage: query?.stage,
      status: query?.status,
      only_slow_or_failed: query?.only_slow_or_failed,
      q: query?.q,
      limit: query?.limit,
      offset: query?.offset,
    });
    return request<SessionTraceResponse>(`/operator/sessions/${encodeURIComponent(sessionId)}/trace${qs}`, { signal });
  },
  getOperatorSessionTraceSummary: (sessionId: string, signal?: AbortSignal) =>
    request<SessionTraceSummaryResponse>(
      `/operator/sessions/${encodeURIComponent(sessionId)}/trace/summary`,
      { signal },
    ),
  getOperatorHighlightLineage: (
    sessionId: string,
    clipId: string,
    params?: { segment_offset?: number; segment_limit?: number },
    signal?: AbortSignal,
  ) => {
    const qs = buildQueryString({
      segment_offset: params?.segment_offset,
      segment_limit: params?.segment_limit,
    });
    return request<HighlightLineageResponse>(
      `/operator/sessions/${encodeURIComponent(sessionId)}/highlights/${encodeURIComponent(clipId)}/lineage${qs}`,
      { signal },
    );
  },
  getOperatorKafka: (signal?: AbortSignal) => request<OperatorKafkaResponse>('/operator/kafka', { signal }),
  getOperatorServices: (signal?: AbortSignal) => request<OperatorServicesResponse>('/operator/services', { signal }),
  getOperatorLogs: (query?: OperatorLogsQuery, signal?: AbortSignal) => {
    const qs = buildQueryString({
      level: query?.level,
      service: query?.service,
      session_id: query?.session_id,
      q: query?.q,
      limit: query?.limit,
      offset: query?.offset,
    });
    return request<OperatorLogsResponse>(`/operator/logs${qs}`, { signal });
  },
  retryOperatorTarget: (payload: OperatorRetryRequest) =>
    request<OperatorRetryResponse>('/operator/retry', jsonRequest('POST', payload)),
};
