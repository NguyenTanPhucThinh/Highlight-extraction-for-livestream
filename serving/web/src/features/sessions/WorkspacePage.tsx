import { ArrowRight, Plus, Radio, Upload } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type { ChannelSummary, LibraryClipItem, SessionSummary, Telemetry } from '../../shared/api/types';
import { formatSkipReason } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { CardGridSkeleton, TableRowsSkeleton } from '../../shared/ui/skeleton';
import { LatestShortsStrip } from './LatestShortsStrip';
import { PipelineSummaryStrip } from './PipelineSummaryStrip';
import { SessionQueueTable } from './SessionQueueTable';

export function WorkspacePage({
  sessionRefreshVersion,
  channelRefreshVersion,
  onOpenUploadDrawer,
}: {
  sessionRefreshVersion: number;
  channelRefreshVersion: number;
  onOpenUploadDrawer?: () => void;
}) {
  const [channels, setChannels] = useState<ChannelSummary[]>([]);
  const [sessions, setSessions] = useState<SessionSummary[]>([]);
  const [telemetry, setTelemetry] = useState<Telemetry | null>(null);
  const [recentShorts, setRecentShorts] = useState<LibraryClipItem[]>([]);
  const [pendingChannels, setPendingChannels] = useState(true);
  const [pendingSessions, setPendingSessions] = useState(true);
  const [error, setError] = useState('');
  const [actionError, setActionError] = useState('');
  const [busySessionId, setBusySessionId] = useState<string | null>(null);
  const [localRev, setLocalRev] = useState(0);

  const bump = useCallback(() => setLocalRev(value => value + 1), []);

  useEffect(() => {
    const controller = new AbortController();
    api
      .channels(controller.signal)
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
  }, [channelRefreshVersion, localRev]);

  useEffect(() => {
    const controller = new AbortController();
    api
      .sessions(controller.signal)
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
  }, [sessionRefreshVersion, localRev]);

  useEffect(() => {
    const controller = new AbortController();
    const load = () => api.telemetry(60, controller.signal).then(setTelemetry).catch(() => {});
    void load();
    const timer = window.setInterval(load, 15_000);
    return () => {
      controller.abort();
      window.clearInterval(timer);
    };
  }, [localRev]);

  useEffect(() => {
    const controller = new AbortController();
    api
      .searchLibraryClips({ vlm_status: 'READY', sort: 'newest', limit: 6 }, controller.signal)
      .then(page => {
        if (!controller.signal.aborted) setRecentShorts(page.items);
      })
      .catch(() => {});
    return () => controller.abort();
  }, [sessionRefreshVersion, localRev]);

  async function stopSession(session: SessionSummary) {
    setBusySessionId(session.session_id);
    setActionError('');
    try {
      await api.stopSession(session.session_id);
      bump();
    } catch (reason) {
      setActionError(errorMessage(reason));
    } finally {
      setBusySessionId(null);
    }
  }

  async function removeSession(session: SessionSummary) {
    if (!window.confirm('Delete this session and its stored segments, features, and clips? This cannot be undone.')) {
      return;
    }
    setBusySessionId(session.session_id);
    setActionError('');
    try {
      await api.deleteSession(session.session_id);
      setSessions(current => current.filter(item => item.session_id !== session.session_id));
      bump();
    } catch (reason) {
      setActionError(errorMessage(reason));
    } finally {
      setBusySessionId(null);
    }
  }

  const liveChannels = channels.filter(item => item.live_status === 'LIVE' || item.live_status === 'RECORDING');
  const sessionsById = new Map(sessions.map(item => [item.session_id, item]));

  return (
    <div className="page-stack">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="page-heading">
          <p className="eyebrow">Livestream Extraction</p>
          <h1>Live Overview</h1>
          <p className="mt-1 text-sm text-muted">
            Monitor live TikTok captures, active highlight extraction progress, and ready-to-publish shorts.
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {onOpenUploadDrawer && (
            <Button type="button" variant="outline" onClick={onOpenUploadDrawer}>
              <Upload size={16} aria-hidden="true" />
              Import Existing Video
            </Button>
          )}
          <Button asChild>
            <Link to="/channels">
              <Plus size={16} aria-hidden="true" />
              Add Channel
            </Link>
          </Button>
        </div>
      </div>

      <Card data-testid="live-hero-strip" aria-label="Live and recording channels" className="space-y-3">
        <div className="surface-heading">
          <div className="flex items-center gap-2">
            <Radio size={18} className="text-live" aria-hidden="true" />
            <h2>Live & Recording Channels</h2>
          </div>
          <Link to="/channels" className="inline-flex min-h-11 items-center gap-1 text-xs font-semibold text-accent hover:underline">
            Manage watchlist <ArrowRight size={14} aria-hidden="true" />
          </Link>
        </div>

        {liveChannels.length ? (
          <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-3">
            {liveChannels.map(channel => {
              const activeSession = channel.active_session_id ? sessionsById.get(channel.active_session_id) : undefined;
              return (
                <div key={channel.channel_id} className="flex flex-col justify-between gap-2 rounded-lg border border-red-200 bg-red-50/40 p-3">
                  <div className="min-w-0 space-y-1">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <span className="font-semibold [overflow-wrap:anywhere]">@{channel.unique_id}</span>
                      <Badge status={channel.live_status} />
                    </div>
                    {channel.display_name && <p className="truncate text-xs text-muted">{channel.display_name}</p>}
                    {activeSession && (
                      <p className="numeric text-xs text-muted">
                        {activeSession.processed_minutes.toFixed(1)} min processed - {activeSession.clip_count} shorts
                      </p>
                    )}
                  </div>
                  <Button asChild variant="outline" className="w-full justify-between">
                    <Link to={channel.active_session_id ? `/sessions/${channel.active_session_id}` : '/channels'}>
                      {channel.active_session_id ? 'Open active session' : 'View channel'}
                      <ArrowRight size={14} aria-hidden="true" />
                    </Link>
                  </Button>
                </div>
              );
            })}
          </div>
        ) : pendingChannels ? (
          <CardGridSkeleton
            cards={3}
            columnsClassName="sm:grid-cols-2 lg:grid-cols-3"
            label="Loading live channels..."
          />
        ) : (
          <p className="rounded-lg bg-canvas p-4 text-sm text-muted">
            All watched channels are currently offline. Captures start automatically as soon as a channel goes live.
          </p>
        )}
      </Card>

      <PipelineSummaryStrip channels={channels} sessions={sessions} telemetry={telemetry} />

      {(error || actionError) && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error || actionError}
        </p>
      )}

      <div className="grid min-w-0 gap-5 lg:grid-cols-[minmax(0,1fr)_minmax(0,2fr)]">
        <Card className="space-y-3" aria-label="Watchlist summary">
          <div className="surface-heading">
            <h2>Watched Channels</h2>
            <Link to="/channels" className="inline-flex min-h-11 items-center gap-1 text-xs font-semibold text-accent hover:underline">
              Manage Channels
            </Link>
          </div>
          {channels.length ? (
            <ul className="divide-y divide-line rounded-lg border border-line">
              {channels.slice(0, 5).map(channel => {
                const skipLabel = formatSkipReason(channel.skip_reason, channel.live_status, channel.enabled);
                return (
                  <li key={channel.channel_id} className="space-y-1 px-3 py-2.5 text-sm">
                    <div className="flex flex-wrap items-center justify-between gap-2">
                      <span className="font-semibold [overflow-wrap:anywhere]">@{channel.unique_id}</span>
                      <div className="flex flex-wrap items-center gap-1.5">
                        <Badge status={channel.priority} />
                        <Badge status={channel.live_status} />
                      </div>
                    </div>
                    <p className="numeric text-xs text-muted">
                      Poll {channel.poll_interval_sec}s
                      {skipLabel ? ` - ${skipLabel}` : ''}
                    </p>
                  </li>
                );
              })}
            </ul>
          ) : pendingChannels ? (
            <TableRowsSkeleton rows={3} columns={2} label="Loading watched channels..." />
          ) : (
            <p className="rounded-lg bg-canvas p-4 text-sm text-muted">
              No watched channels yet. Add a TikTok channel to begin monitoring.
            </p>
          )}
        </Card>

        <SessionQueueTable
          sessions={sessions.slice(0, 6)}
          pending={pendingSessions}
          busySessionId={busySessionId}
          onStop={session => void stopSession(session)}
          onDelete={session => void removeSession(session)}
          headerAction={
            <Link to="/sessions" className="inline-flex min-h-11 items-center gap-1 text-xs font-semibold text-accent hover:underline">
              View All Sessions <ArrowRight size={14} aria-hidden="true" />
            </Link>
          }
        />
      </div>

      <LatestShortsStrip shorts={recentShorts} />
    </div>
  );
}
