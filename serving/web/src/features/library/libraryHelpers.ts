import type {
  ExportCreatePayload,
  ExportScope,
  LibraryChannelSummary,
  LibrarySessionSummary,
} from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';

export type LibraryViewMode = 'list' | 'grid';

const VIEW_MODE_STORAGE_KEY = 'library.viewMode';

export function readStoredViewMode(): LibraryViewMode {
  try {
    return window.localStorage.getItem(VIEW_MODE_STORAGE_KEY) === 'grid' ? 'grid' : 'list';
  } catch {
    return 'list';
  }
}

export function writeStoredViewMode(mode: LibraryViewMode): void {
  try {
    window.localStorage.setItem(VIEW_MODE_STORAGE_KEY, mode);
  } catch {
    // Ignore storage quota or private-browsing errors.
  }
}

export function channelDisplayLabel(channel: LibraryChannelSummary): string {
  return channel.channel_id === 'unassigned'
    ? 'Unassigned Uploads'
    : channel.display_name || `@${channel.unique_id}`;
}

export function sessionDisplayLabel(session: LibrarySessionSummary): string {
  return session.room_title?.trim() || dateLabel(session.started_at);
}

export function libraryRootPath(): string {
  return '/library';
}

export function libraryChannelPath(channelId: string): string {
  return `/library/channels/${encodeURIComponent(channelId)}`;
}

export function librarySessionPath(channelId: string, sessionId: string): string {
  return `/library/channels/${encodeURIComponent(channelId)}/sessions/${encodeURIComponent(sessionId)}`;
}

export function fallbackChannelSummary(channelId: string): LibraryChannelSummary {
  return {
    channel_id: channelId,
    unique_id: channelId,
    display_name: channelId === 'unassigned' ? 'Unassigned Uploads' : null,
    priority: 'normal',
    group_name: null,
    live_status: 'OFFLINE',
    session_count: 0,
    clip_count: 0,
    approved_count: 0,
    latest_session_id: null,
    latest_session_at: null,
  };
}

export function fallbackSessionSummary(
  channelId: string,
  sessionId: string,
  clipCount: number,
): LibrarySessionSummary {
  return {
    session_id: sessionId,
    channel_id: channelId === 'unassigned' ? null : channelId,
    source_mode: 'live',
    room_title: `Session ${sessionId.slice(0, 8)}`,
    status: 'READY',
    started_at: new Date(0).toISOString(),
    duration_sec: null,
    clip_count: clipCount,
    approved_count: 0,
    cover_thumbnail_url: null,
    top_product_name: null,
  };
}

export interface LibraryActionTarget {
  statusLabel: string;
  primaryLabel: string;
  showClear: boolean;
  scope: ExportScope;
  channelId?: string;
  sessionId?: string;
  targetLabel: string;
  payload: ExportCreatePayload;
}

export function resolveLibraryActionTarget({
  selectedClipIds,
  selectedChannel,
  selectedSession,
  filterActive,
}: {
  selectedClipIds: string[];
  selectedChannel: LibraryChannelSummary | null;
  selectedSession: LibrarySessionSummary | null;
  filterActive: boolean;
}): LibraryActionTarget | null {
  if (selectedClipIds.length > 0) {
    const selectionLabel = `${selectedClipIds.length} selected short${selectedClipIds.length === 1 ? '' : 's'}`;
    return {
      statusLabel: `${selectedClipIds.length} short${selectedClipIds.length === 1 ? '' : 's'} selected`,
      primaryLabel: 'Download Selected (.zip)',
      showClear: true,
      scope: 'selected',
      targetLabel: selectionLabel,
      payload: {
        scope: 'selected',
        clip_ids: selectedClipIds,
        include_rejected: false,
        include_thumbnails: false,
      },
    };
  }
  if (!filterActive && selectedSession && selectedSession.clip_count > 0) {
    const label = sessionDisplayLabel(selectedSession);
    return {
      statusLabel: `Viewing ${label}`,
      primaryLabel: 'Download Session (.zip)',
      showClear: false,
      scope: 'session',
      sessionId: selectedSession.session_id,
      targetLabel: label,
      payload: {
        scope: 'session',
        session_id: selectedSession.session_id,
        include_rejected: false,
        include_thumbnails: false,
      },
    };
  }
  if (!filterActive && !selectedSession && selectedChannel && selectedChannel.clip_count > 0) {
    const label = channelDisplayLabel(selectedChannel);
    return {
      statusLabel: `Viewing ${label}`,
      primaryLabel: 'Download Channel (.zip)',
      showClear: false,
      scope: 'channel',
      channelId: selectedChannel.channel_id,
      targetLabel: label,
      payload: {
        scope: 'channel',
        channel_id: selectedChannel.channel_id,
        include_rejected: false,
        include_thumbnails: false,
      },
    };
  }
  return null;
}
