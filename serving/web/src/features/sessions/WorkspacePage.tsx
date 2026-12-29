import { useCallback, useEffect, useState } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type {
  ChannelCreatePayload,
  ChannelSummary,
  ReplayPayload,
  SessionSummary,
  Telemetry,
} from '../../shared/api/types';
import { ChannelWatchlistPanel } from '../channels/ChannelWatchlistPanel';
import { PipelineSummaryStrip } from './PipelineSummaryStrip';
import { ReplayLauncherCard } from './ReplayLauncherCard';
import { SessionQueueTable } from './SessionQueueTable';

export function WorkspacePage({
  sessionRefreshVersion,
  channelRefreshVersion,
}: {
  sessionRefreshVersion: number;
  channelRefreshVersion: number;
}) {
  const [channels, setChannels] = useState<ChannelSummary[]>([]);
  const [sessions, setSessions] = useState<SessionSummary[]>([]);
  const [telemetry, setTelemetry] = useState<Telemetry | null>(null);
  const [pendingChannels, setPendingChannels] = useState(true);
  const [pendingSessions, setPendingSessions] = useState(true);
  const [error, setError] = useState('');
  const [actionError, setActionError] = useState('');
  const [busyChannelId, setBusyChannelId] = useState<string | null>(null);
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

  async function addChannel(payload: ChannelCreatePayload) {
    const created = await api.createChannel(payload);
    setChannels(current => [created, ...current]);
    setActionError('');
  }

  async function toggleChannel(channel: ChannelSummary) {
    setBusyChannelId(channel.channel_id);
    setActionError('');
    try {
      const updated = await api.updateChannel(channel.channel_id, { enabled: !channel.enabled });
      setChannels(current => current.map(item => (item.channel_id === updated.channel_id ? updated : item)));
    } catch (reason) {
      setActionError(errorMessage(reason));
    } finally {
      setBusyChannelId(null);
    }
  }

  async function removeChannel(channel: ChannelSummary) {
    setBusyChannelId(channel.channel_id);
    setActionError('');
    try {
      await api.deleteChannel(channel.channel_id);
      setChannels(current => current.filter(item => item.channel_id !== channel.channel_id));
    } catch (reason) {
      setActionError(errorMessage(reason));
    } finally {
      setBusyChannelId(null);
    }
  }

  async function launchReplay(payload: ReplayPayload) {
    const response = await api.launchReplay(payload);
    bump();
    return response;
  }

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

  return (
    <div className="page-stack">
      <div className="page-heading">
        <p className="eyebrow">Operations</p>
        <h1>Livestream workspace</h1>
        <p className="mt-1 text-sm text-muted">
          Monitor watched TikTok channels, launch deterministic Live Replays, and follow 2-phase highlight extraction.
        </p>
      </div>
      <PipelineSummaryStrip channels={channels} sessions={sessions} telemetry={telemetry} />
      <div className="grid min-w-0 gap-5 lg:grid-cols-2">
        <ChannelWatchlistPanel
          channels={channels}
          pending={pendingChannels}
          busyChannelId={busyChannelId}
          onAdd={addChannel}
          onToggle={toggleChannel}
          onDelete={removeChannel}
        />
        <ReplayLauncherCard onLaunch={launchReplay} />
      </div>
      {(error || actionError) && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error || actionError}
        </p>
      )}
      <SessionQueueTable
        sessions={sessions}
        pending={pendingSessions}
        busySessionId={busySessionId}
        onStop={session => void stopSession(session)}
        onDelete={session => void removeSession(session)}
      />
    </div>
  );
}
