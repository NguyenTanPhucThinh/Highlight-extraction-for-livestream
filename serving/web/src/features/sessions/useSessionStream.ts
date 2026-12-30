import { useEffect, useState } from 'react';
import { apiUrl } from '../../shared/api/client';
import type {
  ClipCutStatus,
  ClipReviewStatus,
  ClipVlmStatus,
  ExportScope,
  ExportStatus,
  UploadStatus,
} from '../../shared/api/types';

const events = [
  'channel.status',
  'session.progress',
  'session.seed_detected',
  'session.clip_cut',
  'session.clip_enriched',
  'session.completed',
  'session.failed',
  'upload.progress',
  'export.progress',
  'export.ready',
  'clip.reviewed',
  'session.resync',
];

export interface ClipCutSseEvent {
  session_id: string;
  clip_id: string;
  highlight_id: string;
  cut_status?: ClipCutStatus;
  vlm_status?: ClipVlmStatus;
  stream_url?: string | null;
  download_url?: string | null;
}

export interface ClipEnrichedSseEvent {
  session_id: string;
  clip_id: string;
  highlight_id: string;
  vlm_status: ClipVlmStatus;
  product_name?: string | null;
  price_text?: string | null;
  promo_text?: string | null;
  image_url?: string | null;
}

export interface UploadProgressSseEvent {
  upload_id: string;
  channel_id?: string | null;
  status: UploadStatus;
  bytes_received: number;
  total_bytes: number;
  session_id?: string | null;
  error_message?: string | null;
}

export interface ExportSseEvent {
  job_id: string;
  scope: ExportScope;
  status: ExportStatus;
  total_clips: number;
  processed_clips: number;
  file_size_bytes?: number | null;
  expires_at?: string | null;
  error_message?: string | null;
  download_url?: string | null;
}

export interface ClipReviewedSseEvent {
  clip_id: string;
  session_id: string;
  review_status: ClipReviewStatus;
  review_note?: string | null;
  reviewed_at?: string | null;
}

const RELOAD_SESSION_EVENTS = new Set([
  'session.progress',
  'session.seed_detected',
  'session.completed',
  'session.failed',
  'session.clip_cut',
]);

export interface StreamChange {
  sessionIds: string[];
  reloadSessionIds: string[];
  channelsChanged: boolean;
  globalSync: boolean;
  clipCutEvents: ClipCutSseEvent[];
  clipEnrichedEvents: ClipEnrichedSseEvent[];
  uploadEvents: UploadProgressSseEvent[];
  exportEvents: ExportSseEvent[];
  clipReviewedEvents: ClipReviewedSseEvent[];
}

export function useSessionStream(onChange: (change: StreamChange) => void) {
  const [connection, setConnection] = useState<'connecting' | 'live' | 'polling'>('connecting');

  useEffect(() => {
    const source = new EventSource(apiUrl('/api/v1/sessions/stream'));
    let pending: number | undefined;
    let polling: number | undefined;
    const queuedSessions = new Set<string>();
    const queuedReloadSessions = new Set<string>();
    let channelsChanged = false;
    let globalSync = false;
    let clipCutEvents: ClipCutSseEvent[] = [];
    let clipEnrichedEvents: ClipEnrichedSseEvent[] = [];
    let uploadEvents: UploadProgressSseEvent[] = [];
    let exportEvents: ExportSseEvent[] = [];
    let clipReviewedEvents: ClipReviewedSseEvent[] = [];

    function scheduleFlush() {
      if (pending !== undefined) return;
      pending = window.setTimeout(() => {
        pending = undefined;
        const change: StreamChange = {
          sessionIds: [...queuedSessions],
          reloadSessionIds: [...queuedReloadSessions],
          channelsChanged,
          globalSync,
          clipCutEvents,
          clipEnrichedEvents,
          uploadEvents,
          exportEvents,
          clipReviewedEvents,
        };
        queuedSessions.clear();
        queuedReloadSessions.clear();
        channelsChanged = false;
        globalSync = false;
        clipCutEvents = [];
        clipEnrichedEvents = [];
        uploadEvents = [];
        exportEvents = [];
        clipReviewedEvents = [];
        onChange(change);
      }, 100);
    }

    function onEvent(event: Event) {
      if (!(event instanceof MessageEvent)) {
        globalSync = true;
        channelsChanged = true;
        scheduleFlush();
        return;
      }
      let payload: Record<string, unknown> | null = null;
      try {
        payload = JSON.parse(event.data) as Record<string, unknown>;
      } catch {
        return;
      }
      if (!payload || typeof payload !== 'object') return;
      if (event.type === 'channel.status') {
        channelsChanged = true;
        scheduleFlush();
        return;
      }
      if (event.type === 'session.resync') {
        globalSync = true;
        channelsChanged = true;
        scheduleFlush();
        return;
      }
      if (event.type === 'upload.progress' && typeof payload.upload_id === 'string') {
        uploadEvents.push(payload as unknown as UploadProgressSseEvent);
        if (typeof payload.session_id === 'string') {
          queuedSessions.add(payload.session_id);
        }
        scheduleFlush();
        return;
      }
      if ((event.type === 'export.progress' || event.type === 'export.ready') && typeof payload.job_id === 'string') {
        exportEvents.push(payload as unknown as ExportSseEvent);
        scheduleFlush();
        return;
      }
      if (event.type === 'clip.reviewed' && typeof payload.clip_id === 'string') {
        clipReviewedEvents.push(payload as unknown as ClipReviewedSseEvent);
        if (typeof payload.session_id === 'string') {
          queuedSessions.add(payload.session_id);
        }
        scheduleFlush();
        return;
      }
      const sessionId = payload.session_id;
      if (typeof sessionId === 'string') {
        queuedSessions.add(sessionId);
        if (RELOAD_SESSION_EVENTS.has(event.type)) {
          queuedReloadSessions.add(sessionId);
        }
        if (event.type === 'session.clip_cut' && typeof payload.clip_id === 'string') {
          clipCutEvents.push(payload as unknown as ClipCutSseEvent);
        } else if (event.type === 'session.clip_enriched' && typeof payload.clip_id === 'string') {
          clipEnrichedEvents.push(payload as unknown as ClipEnrichedSseEvent);
        }
        scheduleFlush();
        return;
      }
      globalSync = true;
      scheduleFlush();
    }

    source.onopen = () => {
      setConnection('live');
      window.clearInterval(polling);
      polling = undefined;
      globalSync = true;
      channelsChanged = true;
      scheduleFlush();
    };

    source.onerror = () => {
      setConnection('polling');
      if (polling === undefined) {
        globalSync = true;
        channelsChanged = true;
        scheduleFlush();
        polling = window.setInterval(() => {
          globalSync = true;
          channelsChanged = true;
          scheduleFlush();
        }, 5000);
      }
    };

    for (const eventName of events) {
      source.addEventListener(eventName, onEvent);
    }

    return () => {
      source.close();
      window.clearTimeout(pending);
      window.clearInterval(polling);
    };
  }, [onChange]);

  return connection;
}
