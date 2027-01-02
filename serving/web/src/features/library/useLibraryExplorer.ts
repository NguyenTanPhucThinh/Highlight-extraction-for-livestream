import { useCallback, useEffect, useMemo, useState } from 'react';
import { matchPath, useLocation, useNavigate } from 'react-router-dom';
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
import {
  fallbackChannelSummary,
  fallbackSessionSummary,
  libraryChannelPath,
  libraryRootPath,
  librarySessionPath,
} from './libraryHelpers';

const LIBRARY_SESSIONS_BATCH = 20;
const LIBRARY_CLIPS_BATCH = 24;

export function useLibraryExplorer() {
  const location = useLocation();
  const navigate = useNavigate();

  const sessionMatch = matchPath('/library/channels/:channelId/sessions/:sessionId', location.pathname);
  const channelMatch = sessionMatch ?? matchPath('/library/channels/:channelId', location.pathname);
  const routeChannelId = channelMatch?.params.channelId
    ? decodeURIComponent(channelMatch.params.channelId)
    : null;
  const routeSessionId = sessionMatch?.params.sessionId
    ? decodeURIComponent(sessionMatch.params.sessionId)
    : null;

  const [channels, setChannels] = useState<LibraryChannelSummary[]>([]);
  const [sessions, setSessions] = useState<LibrarySessionSummary[]>([]);
  const [hasMoreSessions, setHasMoreSessions] = useState(false);
  const [loadingMoreSessions, setLoadingMoreSessions] = useState(false);
  const [clips, setClips] = useState<LibraryClipItem[]>([]);
  const [totalClips, setTotalClips] = useState(0);
  const [loadingMoreClips, setLoadingMoreClips] = useState(false);

  const [cachedChannel, setCachedChannel] = useState<LibraryChannelSummary | null>(null);
  const [cachedSession, setCachedSession] = useState<LibrarySessionSummary | null>(null);
  const [filters, setFilters] = useState<LibraryFilterState>(DEFAULT_LIBRARY_FILTERS);

  const [pendingChannels, setPendingChannels] = useState(true);
  const [pendingSessions, setPendingSessions] = useState(false);
  const [pendingClips, setPendingClips] = useState(false);
  const [error, setError] = useState('');

  const [selectedClipIds, setSelectedClipIds] = useState<string[]>([]);
  const [previewClip, setPreviewClip] = useState<LibraryClipItem | null>(null);
  const [busyClipId, setBusyClipId] = useState<string | null>(null);

  const filterActive = hasActiveLibraryFilters(filters);

  const selectedChannel = useMemo(() => {
    if (!routeChannelId) return null;
    return (
      channels.find(channel => channel.channel_id === routeChannelId) ??
      (cachedChannel?.channel_id === routeChannelId ? cachedChannel : fallbackChannelSummary(routeChannelId))
    );
  }, [cachedChannel, channels, routeChannelId]);

  const selectedSession = useMemo(() => {
    if (!routeSessionId) return null;
    return (
      sessions.find(session => session.session_id === routeSessionId) ??
      (cachedSession?.session_id === routeSessionId
        ? cachedSession
        : fallbackSessionSummary(routeChannelId ?? 'unassigned', routeSessionId, totalClips))
    );
  }, [cachedSession, routeChannelId, routeSessionId, sessions, totalClips]);

  useEffect(() => {
    setSelectedClipIds([]);
    setPreviewClip(null);
    setFilters(DEFAULT_LIBRARY_FILTERS);
    setClips([]);
    setTotalClips(0);
  }, [routeChannelId, routeSessionId]);

  useEffect(() => {
    setSessions([]);
    setHasMoreSessions(false);
  }, [routeChannelId]);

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
    if (!routeChannelId || filterActive) return;
    const controller = new AbortController();
    setPendingSessions(true);
    api
      .getLibraryChannelSessions(
        routeChannelId,
        { limit: LIBRARY_SESSIONS_BATCH + 1, offset: 0 },
        controller.signal,
      )
      .then(result => {
        if (!controller.signal.aborted) {
          setHasMoreSessions(result.length > LIBRARY_SESSIONS_BATCH);
          setSessions(result.slice(0, LIBRARY_SESSIONS_BATCH));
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
  }, [routeChannelId, filterActive]);

  useEffect(() => {
    if (!routeSessionId && !filterActive) return;
    const controller = new AbortController();
    setPendingClips(true);
    const query = filtersToQuery(filters, routeChannelId, routeSessionId);
    api
      .searchLibraryClips({ ...query, limit: LIBRARY_CLIPS_BATCH, offset: 0 }, controller.signal)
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
  }, [filters, routeChannelId, routeSessionId, filterActive]);

  const openAllChannels = useCallback(() => {
    setFilters(DEFAULT_LIBRARY_FILTERS);
    setSelectedClipIds([]);
    setPreviewClip(null);
    const target = libraryRootPath();
    if (location.pathname !== target) navigate(target);
  }, [location.pathname, navigate]);

  const openChannel = useCallback(
    (channel: LibraryChannelSummary) => {
      setCachedChannel(channel);
      setFilters(DEFAULT_LIBRARY_FILTERS);
      setSelectedClipIds([]);
      setPreviewClip(null);
      navigate(libraryChannelPath(channel.channel_id));
    },
    [navigate],
  );

  const openSession = useCallback(
    (session: LibrarySessionSummary) => {
      setCachedSession(session);
      setSelectedClipIds([]);
      setPreviewClip(null);
      const targetChannelId = routeChannelId ?? session.channel_id ?? 'unassigned';
      navigate(librarySessionPath(targetChannelId, session.session_id));
    },
    [navigate, routeChannelId],
  );

  const backToChannel = useCallback(() => {
    setFilters(DEFAULT_LIBRARY_FILTERS);
    setSelectedClipIds([]);
    setPreviewClip(null);
    if (routeChannelId) {
      navigate(libraryChannelPath(routeChannelId));
    } else {
      const target = libraryRootPath();
      if (location.pathname !== target) navigate(target);
    }
  }, [location.pathname, navigate, routeChannelId]);

  const loadMoreSessions = useCallback(async () => {
    if (!routeChannelId || loadingMoreSessions || !hasMoreSessions) return;
    setLoadingMoreSessions(true);
    setError('');
    try {
      const result = await api.getLibraryChannelSessions(routeChannelId, {
        limit: LIBRARY_SESSIONS_BATCH + 1,
        offset: sessions.length,
      });
      setHasMoreSessions(result.length > LIBRARY_SESSIONS_BATCH);
      const batch = result.slice(0, LIBRARY_SESSIONS_BATCH);
      setSessions(current => {
        const seen = new Set(current.map(s => s.session_id));
        return [...current, ...batch.filter(s => !seen.has(s.session_id))];
      });
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setLoadingMoreSessions(false);
    }
  }, [hasMoreSessions, loadingMoreSessions, routeChannelId, sessions.length]);

  const loadMoreClips = useCallback(async () => {
    if ((!routeSessionId && !filterActive) || loadingMoreClips || clips.length >= totalClips) return;
    setLoadingMoreClips(true);
    setError('');
    try {
      const query = filtersToQuery(filters, routeChannelId, routeSessionId);
      const page = await api.searchLibraryClips({
        ...query,
        limit: LIBRARY_CLIPS_BATCH,
        offset: clips.length,
      });
      setClips(current => {
        const seen = new Set(current.map(c => c.clip_id));
        return [...current, ...page.items.filter(c => !seen.has(c.clip_id))];
      });
      setTotalClips(page.total);
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setLoadingMoreClips(false);
    }
  }, [clips.length, filterActive, filters, loadingMoreClips, routeChannelId, routeSessionId, totalClips]);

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
    hasMoreSessions,
    loadingMoreSessions,
    loadMoreSessions,
    clips,
    totalClips,
    hasMoreClips: clips.length < totalClips,
    loadingMoreClips,
    loadMoreClips,
    selectedChannel,
    selectedSession,
    openAllChannels,
    openChannel,
    openSession,
    backToChannel,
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
