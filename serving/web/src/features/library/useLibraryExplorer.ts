import { useCallback, useEffect, useState } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type {
  ClipReviewStatus,
  LibraryChannelSummary,
  LibraryClipItem,
  LibrarySessionSummary,
} from '../../shared/api/types';
import {
  DEFAULT_LIBRARY_FILTERS,
  filtersToQuery,
  hasActiveLibraryFilters,
  type LibraryFilterState,
} from './CrossLibraryFilterBar';

export function useLibraryExplorer() {
  const [channels, setChannels] = useState<LibraryChannelSummary[]>([]);
  const [sessions, setSessions] = useState<LibrarySessionSummary[]>([]);
  const [clips, setClips] = useState<LibraryClipItem[]>([]);
  const [totalClips, setTotalClips] = useState(0);

  const [selectedChannel, setSelectedChannel] = useState<LibraryChannelSummary | null>(null);
  const [selectedSession, setSelectedSession] = useState<LibrarySessionSummary | null>(null);
  const [filters, setFilters] = useState<LibraryFilterState>(DEFAULT_LIBRARY_FILTERS);

  const [pendingChannels, setPendingChannels] = useState(true);
  const [pendingSessions, setPendingSessions] = useState(false);
  const [pendingClips, setPendingClips] = useState(false);
  const [error, setError] = useState('');

  const [selectedClipIds, setSelectedClipIds] = useState<string[]>([]);
  const [previewClip, setPreviewClip] = useState<LibraryClipItem | null>(null);
  const [busyClipId, setBusyClipId] = useState<string | null>(null);

  const filterActive = hasActiveLibraryFilters(filters);

  useEffect(() => {
    const controller = new AbortController();
    setPendingChannels(true);
    api
      .getLibraryChannels(controller.signal)
      .then(result => {
        if (!controller.signal.aborted) {
          setChannels(result);
          setError('');
        }
      })
      .catch(reason => {
        if (!controller.signal.aborted) setError(errorMessage(reason));
      })
      .finally(() => {
        if (!controller.signal.aborted) setPendingChannels(false);
      });
    return () => controller.abort();
  }, []);

  useEffect(() => {
    if (!selectedChannel || filterActive) return;
    const controller = new AbortController();
    setPendingSessions(true);
    api
      .getLibraryChannelSessions(selectedChannel.channel_id, { limit: 100 }, controller.signal)
      .then(result => {
        if (!controller.signal.aborted) {
          setSessions(result);
          setError('');
        }
      })
      .catch(reason => {
        if (!controller.signal.aborted) setError(errorMessage(reason));
      })
      .finally(() => {
        if (!controller.signal.aborted) setPendingSessions(false);
      });
    return () => controller.abort();
  }, [selectedChannel, filterActive]);

  useEffect(() => {
    if (!selectedSession && !filterActive) return;
    const controller = new AbortController();
    setPendingClips(true);
    const query = filtersToQuery(
      filters,
      selectedChannel?.channel_id ?? null,
      selectedSession?.session_id ?? null,
    );
    api
      .searchLibraryClips(query, controller.signal)
      .then(page => {
        if (!controller.signal.aborted) {
          setClips(page.items);
          setTotalClips(page.total);
          setError('');
        }
      })
      .catch(reason => {
        if (!controller.signal.aborted) setError(errorMessage(reason));
      })
      .finally(() => {
        if (!controller.signal.aborted) setPendingClips(false);
      });
    return () => controller.abort();
  }, [filters, selectedChannel, selectedSession, filterActive]);

  const toggleSelectClip = useCallback((clipId: string) => {
    setSelectedClipIds(current =>
      current.includes(clipId) ? current.filter(id => id !== clipId) : [...current, clipId],
    );
  }, []);

  const clearSelection = useCallback(() => setSelectedClipIds([]), []);

  const handleQuickReview = useCallback(async (clip: LibraryClipItem, nextStatus: ClipReviewStatus) => {
    setBusyClipId(clip.clip_id);
    setError('');
    try {
      const updated = await api.reviewClip(clip.clip_id, {
        review_status: nextStatus,
        review_note: clip.review_note,
      });
      setClips(current =>
        current.map(item =>
          item.clip_id === clip.clip_id
            ? {
                ...item,
                review_status: updated.review_status,
                review_note: updated.review_note,
                reviewed_at: updated.reviewed_at,
              }
            : item,
        ),
      );
      setPreviewClip(current =>
        current && current.clip_id === clip.clip_id
          ? {
              ...current,
              review_status: updated.review_status,
              review_note: updated.review_note,
              reviewed_at: updated.reviewed_at,
            }
          : current,
      );
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setBusyClipId(null);
    }
  }, []);

  return {
    channels,
    sessions,
    clips,
    totalClips,
    selectedChannel,
    setSelectedChannel,
    selectedSession,
    setSelectedSession,
    filters,
    setFilters,
    filterActive,
    pendingChannels,
    pendingSessions,
    pendingClips,
    error,
    selectedClipIds,
    toggleSelectClip,
    clearSelection,
    previewClip,
    setPreviewClip,
    busyClipId,
    handleQuickReview,
  };
}
