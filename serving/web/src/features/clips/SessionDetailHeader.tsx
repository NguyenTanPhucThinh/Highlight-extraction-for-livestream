import { Archive, ArrowLeft, ExternalLink, Square, Trash2 } from 'lucide-react';
import { useState } from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type { SessionDetail, SessionEngagementSummary } from '../../shared/api/types';
import { dateLabel, durationLabel, formatSessionStatus } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

function formatMetric(value: number | null | undefined): string {
  if (value === null || value === undefined) return 'No data available';
  return value.toLocaleString();
}

export function SessionDetailHeader({
  session,
  engagement,
  onDownloadSessionZip,
  onReload,
}: {
  session: SessionDetail;
  engagement?: SessionEngagementSummary | null;
  onDownloadSessionZip: () => void;
  onReload: () => void;
}) {
  const navigate = useNavigate();
  const [busy, setBusy] = useState(false);
  const [actionError, setActionError] = useState('');

  const canStop = session.status === 'RECORDING' || session.status === 'STREAMING';
  const canDelete = session.status === 'READY' || session.status === 'PARTIAL' || session.status === 'FAILED';
  const title = session.unique_id
    ? `@${session.unique_id}`
    : session.room_title || 'Uploaded Video';

  const hasAnyEngagement =
    engagement != null &&
    (engagement.viewer_peak !== null ||
      engagement.likes_total !== null ||
      engagement.comments_total !== null ||
      engagement.gifts_total !== null ||
      engagement.shopping_events_total !== null);

  async function handleStop() {
    setBusy(true);
    setActionError('');
    try {
      await api.stopSession(session.session_id);
      onReload();
    } catch (reason) {
      setActionError(errorMessage(reason));
    } finally {
      setBusy(false);
    }
  }

  async function handleDelete() {
    if (!window.confirm('Delete this session and its stored segments, features, and clips? This cannot be undone.')) {
      return;
    }
    setBusy(true);
    setActionError('');
    try {
      await api.deleteSession(session.session_id);
      navigate('/sessions');
    } catch (reason) {
      setActionError(errorMessage(reason));
      setBusy(false);
    }
  }

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <Button asChild variant="ghost">
          <Link to="/sessions">
            <ArrowLeft size={16} aria-hidden="true" />
            Back to Sessions
          </Link>
        </Button>

        <div className="flex flex-wrap items-center gap-2">
          <Button asChild variant="outline">
            <Link to={`/operator/sessions/${session.session_id}/trace`}>
              <ExternalLink size={15} aria-hidden="true" />
              Inspect in Operator Trace
            </Link>
          </Button>
          <Button type="button" variant="outline" onClick={onDownloadSessionZip}>
            <Archive size={15} aria-hidden="true" />
            Download Session ZIP
          </Button>
          {canStop && (
            <Button type="button" variant="outline" disabled={busy} onClick={() => void handleStop()}>
              <Square size={15} aria-hidden="true" />
              Stop Session
            </Button>
          )}
          {canDelete && (
            <Button type="button" variant="danger" disabled={busy} onClick={() => void handleDelete()}>
              <Trash2 size={15} aria-hidden="true" />
              Delete
            </Button>
          )}
        </div>
      </div>

      <div className="page-heading space-y-2">
        <div className="flex flex-wrap items-center gap-2">
          <span className="rounded-full bg-slate-100 px-2.5 py-0.5 text-xs font-semibold text-ink">
            {session.source_mode === 'live' ? 'Live Capture' : 'Uploaded Video'}
          </span>
          <Badge status={session.status} label={formatSessionStatus(session.status)} />
          <span className="numeric text-xs text-muted" title={session.session_id}>
            ID: {session.session_id.slice(0, 8)}
          </span>
        </div>

        <h1 className="[overflow-wrap:anywhere]">{title}</h1>
        {session.room_title && session.unique_id && (
          <p className="text-base font-medium text-ink [overflow-wrap:anywhere]">{session.room_title}</p>
        )}

        <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-muted">
          <span>
            Started: <time dateTime={session.started_at}>{dateLabel(session.started_at)}</time>
          </span>
          <span>
            Ended:{' '}
            {session.ended_at ? <time dateTime={session.ended_at}>{dateLabel(session.ended_at)}</time> : 'In progress'}
          </span>
          <span className="numeric">Duration: {durationLabel(session.duration_sec)}</span>
          <span className="numeric">Shorts extracted: {session.clip_count}</span>
        </div>

        {session.error_message && (
          <p role="alert" className="text-sm text-red-700">
            {session.error_message}
          </p>
        )}
        {actionError && (
          <p role="alert" className="text-sm text-red-700">
            {actionError}
          </p>
        )}
      </div>

      <Card data-testid="session-engagement-summary" aria-label="Session engagement summary" className="p-4">
        {!hasAnyEngagement ? (
          <div className="flex flex-wrap items-center justify-between gap-2 text-sm">
            <span className="font-semibold text-ink">Engagement Summary</span>
            <span className="text-muted">No data available</span>
          </div>
        ) : (
          <dl className="grid grid-cols-2 gap-3 sm:grid-cols-5">
            <div>
              <dt className="text-xs text-muted">Viewer Peak</dt>
              <dd className="numeric text-sm font-semibold text-ink">{formatMetric(engagement?.viewer_peak)}</dd>
            </div>
            <div>
              <dt className="text-xs text-muted">Likes</dt>
              <dd className="numeric text-sm font-semibold text-ink">{formatMetric(engagement?.likes_total)}</dd>
            </div>
            <div>
              <dt className="text-xs text-muted">Comments</dt>
              <dd className="numeric text-sm font-semibold text-ink">{formatMetric(engagement?.comments_total)}</dd>
            </div>
            <div>
              <dt className="text-xs text-muted">Gifts</dt>
              <dd className="numeric text-sm font-semibold text-ink">{formatMetric(engagement?.gifts_total)}</dd>
            </div>
            <div>
              <dt className="text-xs text-muted">Shopping Events</dt>
              <dd className="numeric text-sm font-semibold text-ink">
                {formatMetric(engagement?.shopping_events_total)}
              </dd>
            </div>
          </dl>
        )}
      </Card>
    </div>
  );
}
