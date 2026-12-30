import { Search, Upload } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type { SessionSummary } from '../../shared/api/types';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { SessionQueueTable } from './SessionQueueTable';

type StatusFilter = 'all' | 'active' | 'ready' | 'failed';
type SourceFilter = 'all' | 'live' | 'replay';
const SESSIONS_BATCH_SIZE = 20;

export function SessionsListPage({
  sessionRefreshVersion = 0,
  onOpenUploadDrawer,
}: {
  sessionRefreshVersion?: number;
  onOpenUploadDrawer?: () => void;
}) {
  const [sessions, setSessions] = useState<SessionSummary[]>([]);
  const [pending, setPending] = useState(true);
  const [loadingMore, setLoadingMore] = useState(false);
  const [hasMore, setHasMore] = useState(false);
  const [error, setError] = useState('');
  const [busySessionId, setBusySessionId] = useState<string | null>(null);
  const [statusFilter, setStatusFilter] = useState<StatusFilter>('all');
  const [sourceFilter, setSourceFilter] = useState<SourceFilter>('all');
  const [query, setQuery] = useState('');
  const [localRev, setLocalRev] = useState(0);

  const bump = useCallback(() => setLocalRev(v => v + 1), []);
  const serverStatus = statusFilter === 'failed' ? 'FAILED' : undefined;

  useEffect(() => {
    const controller = new AbortController();
    setPending(true);
    api
      .sessions({ status: serverStatus, limit: SESSIONS_BATCH_SIZE + 1, offset: 0 }, controller.signal)
      .then(rows => {
        if (!controller.signal.aborted) {
          setHasMore(rows.length > SESSIONS_BATCH_SIZE);
          setSessions(rows.slice(0, SESSIONS_BATCH_SIZE));
          setError('');
        }
      })
      .catch(reason => {
        if (!controller.signal.aborted) setError(errorMessage(reason));
      })
      .finally(() => {
        if (!controller.signal.aborted) setPending(false);
      });
    return () => controller.abort();
  }, [serverStatus, sessionRefreshVersion, localRev]);

  async function handleLoadMore() {
    if (loadingMore || !hasMore) return;
    setLoadingMore(true);
    setError('');
    try {
      const rows = await api.sessions({
        status: serverStatus,
        limit: SESSIONS_BATCH_SIZE + 1,
        offset: sessions.length,
      });
      setHasMore(rows.length > SESSIONS_BATCH_SIZE);
      const batch = rows.slice(0, SESSIONS_BATCH_SIZE);
      setSessions(current => {
        const seen = new Set(current.map(item => item.session_id));
        return [...current, ...batch.filter(item => !seen.has(item.session_id))];
      });
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setLoadingMore(false);
    }
  }

  async function handleStop(session: SessionSummary) {
    setBusySessionId(session.session_id);
    setError('');
    try {
      await api.stopSession(session.session_id);
      bump();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setBusySessionId(null);
    }
  }

  async function handleDelete(session: SessionSummary) {
    if (!window.confirm('Delete this session and its stored segments, features, and clips? This cannot be undone.')) {
      return;
    }
    setBusySessionId(session.session_id);
    setError('');
    try {
      await api.deleteSession(session.session_id);
      setSessions(current => current.filter(item => item.session_id !== session.session_id));
      bump();
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setBusySessionId(null);
    }
  }

  const normalizedQuery = query.trim().toLowerCase();
  const filtered = sessions.filter(session => {
    if (statusFilter === 'active' && !['RECORDING', 'STREAMING', 'FINALIZING'].includes(session.status)) {
      return false;
    }
    if (statusFilter === 'ready' && !['READY', 'PARTIAL'].includes(session.status)) {
      return false;
    }
    if (statusFilter === 'failed' && session.status !== 'FAILED') {
      return false;
    }
    if (sourceFilter !== 'all' && session.source_mode !== sourceFilter) {
      return false;
    }
    if (normalizedQuery) {
      const haystack = [session.unique_id ?? '', session.room_title ?? '', session.session_id]
        .join(' ')
        .toLowerCase();
      if (!haystack.includes(normalizedQuery)) return false;
    }
    return true;
  });

  return (
    <div className="page-stack">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="page-heading">
          <p className="eyebrow">Livestream Extraction</p>
          <h1>Livestream Sessions</h1>
          <p className="mt-1 text-sm text-muted">
            Inspect live captures and uploaded recordings, monitor stage progress, or open a session timeline.
          </p>
        </div>
        {onOpenUploadDrawer && (
          <Button type="button" variant="outline" onClick={onOpenUploadDrawer}>
            <Upload size={16} aria-hidden="true" />
            Import Existing Video
          </Button>
        )}
      </div>

      <Card className="grid gap-3 sm:grid-cols-[minmax(0,2fr)_11rem_12rem]">
        <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
          Search sessions
          <div className="relative flex items-center">
            <Search size={15} className="pointer-events-none absolute left-3 text-muted" aria-hidden="true" />
            <input
              type="search"
              className="field w-full pl-9"
              placeholder="Channel handle or livestream title"
              value={query}
              onChange={event => setQuery(event.target.value)}
            />
          </div>
        </label>
        <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
          Status
          <select
            aria-label="Filter by status"
            className="field min-w-0"
            value={statusFilter}
            onChange={event => setStatusFilter(event.target.value as StatusFilter)}
          >
            <option value="all">All</option>
            <option value="active">Active</option>
            <option value="ready">Ready</option>
            <option value="failed">Failed</option>
          </select>
        </label>
        <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
          Source mode
          <select
            aria-label="Filter by source mode"
            className="field min-w-0"
            value={sourceFilter}
            onChange={event => setSourceFilter(event.target.value as SourceFilter)}
          >
            <option value="all">All</option>
            <option value="live">Live</option>
            <option value="replay">Uploaded / Replay</option>
          </select>
        </label>
      </Card>

      {error && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error}
        </p>
      )}

      <SessionQueueTable
        title={`Sessions (${filtered.length})`}
        sessions={filtered}
        pending={pending}
        busySessionId={busySessionId}
        hasMore={hasMore}
        loadingMore={loadingMore}
        countLabel={`Showing ${filtered.length} sessions`}
        onLoadMore={() => void handleLoadMore()}
        onStop={session => void handleStop(session)}
        onDelete={session => void handleDelete(session)}
        emptyMessage="No sessions match the selected filters."
      />
    </div>
  );
}
