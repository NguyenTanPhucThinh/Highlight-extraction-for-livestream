import { ArrowUpRight, Check, Copy, Square, Trash2 } from 'lucide-react';
import { useState } from 'react';
import { Link } from 'react-router-dom';
import type { SessionSummary } from '../../shared/api/types';
import { dateLabel, durationLabel, formatSessionStatus } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { Progress } from '../../shared/ui/progress';
import { TableRowsSkeleton } from '../../shared/ui/skeleton';

function sessionChannelLabel(session: SessionSummary): string {
  if (session.unique_id) return `@${session.unique_id}`;
  return session.source_mode === 'live' ? 'Live channel' : 'Unassigned Upload';
}

function sessionTitleLabel(session: SessionSummary): string {
  if (session.room_title?.trim()) return session.room_title.trim();
  return 'Untitled livestream';
}

export function SessionQueueTable({
  sessions,
  pending,
  busySessionId,
  onStop,
  onDelete,
  title = 'Active and recent sessions',
  emptyMessage,
  headerAction,
  hasMore = false,
  loadingMore = false,
  onLoadMore,
  countLabel,
}: {
  sessions: SessionSummary[];
  pending: boolean;
  busySessionId: string | null;
  onStop: (session: SessionSummary) => void;
  onDelete: (session: SessionSummary) => void;
  title?: string;
  emptyMessage?: string;
  headerAction?: React.ReactNode;
  hasMore?: boolean;
  loadingMore?: boolean;
  onLoadMore?: () => void;
  countLabel?: string;
}) {
  const [copiedId, setCopiedId] = useState<string | null>(null);
  const activeStatuses = new Set(['RECORDING', 'STREAMING']);
  const terminalStatuses = new Set(['READY', 'PARTIAL', 'FAILED']);

  function copySessionId(sessionId: string) {
    if (navigator.clipboard?.writeText) {
      void navigator.clipboard.writeText(sessionId).catch(() => {});
    }
    setCopiedId(sessionId);
    window.setTimeout(() => {
      setCopiedId(current => (current === sessionId ? null : current));
    }, 1500);
  }

  return (
    <Card className="space-y-3">
      <div className="surface-heading">
        <h2>{title}</h2>
        {headerAction}
      </div>
      <div className="overflow-x-auto">
      <table
        aria-label={title}
        data-testid="session-queue-table"
        className="block w-full text-left text-sm lg:table lg:table-fixed"
      >
        <thead className="sr-only lg:not-sr-only">
          <tr className="border-b border-line text-xs text-muted">
            <th scope="col" className="w-[26%] py-2 pr-3">
              Channel & Livestream
            </th>
            <th scope="col" className="w-[18%] px-2 py-2">
              Status
            </th>
            <th scope="col" className="w-[20%] px-2 py-2">
              Stage Progress
            </th>
            <th scope="col" className="w-[14%] px-2 py-2">
              Duration & Shorts
            </th>
            <th scope="col" className="w-[12%] px-2 py-2">
              Started
            </th>
            <th scope="col" className="w-[10%] py-2 pl-2 text-right">
              Actions
            </th>
          </tr>
        </thead>
        <tbody className="block lg:table-row-group">
          {sessions.map(session => {
            const channelLabel = sessionChannelLabel(session);
            const titleLabel = sessionTitleLabel(session);
            const canStop = activeStatuses.has(session.status);
            const canDelete = terminalStatuses.has(session.status);
            const busy = busySessionId !== null;
            const progressPct =
              session.total_segments > 0
                ? Math.min(100, Math.round((session.processed_segments / session.total_segments) * 100))
                : session.status === 'READY'
                  ? 100
                  : 0;

            return (
              <tr
                key={session.session_id}
                className="grid grid-cols-2 gap-x-4 gap-y-2 border-b border-line py-3 last:border-b-0 lg:table-row lg:py-0"
              >
                <th
                  scope="row"
                  className="col-span-2 min-w-0 text-left font-medium [overflow-wrap:anywhere] lg:py-3 lg:pr-3"
                >
                  <div className="flex flex-wrap items-center gap-2">
                    <Link
                      className="font-semibold text-ink underline-offset-4 hover:text-accent hover:underline"
                      to={`/sessions/${session.session_id}`}
                    >
                      {channelLabel}
                    </Link>
                    <span className="rounded bg-slate-100 px-1.5 py-0.5 text-[11px] font-medium text-muted">
                      {session.source_mode === 'live' ? 'Live' : 'Uploaded / Replay'}
                    </span>
                  </div>
                  <p className="mt-0.5 truncate text-xs font-normal text-ink">{titleLabel}</p>
                  <div className="mt-1 flex items-center gap-1.5 text-[11px] font-normal text-muted">
                    <span className="numeric" title={session.session_id}>
                      ID: {session.session_id.slice(0, 8)}
                    </span>
                    <button
                      type="button"
                      className="inline-flex items-center gap-1 rounded px-1 py-0.5 text-[11px] text-muted hover:bg-slate-100 hover:text-ink"
                      aria-label={`Copy session ID ${session.session_id}`}
                      onClick={() => copySessionId(session.session_id)}
                    >
                      {copiedId === session.session_id ? (
                        <>
                          <Check size={11} aria-hidden="true" /> Copied
                        </>
                      ) : (
                        <>
                          <Copy size={11} aria-hidden="true" /> Copy
                        </>
                      )}
                    </button>
                  </div>
                </th>
                <td className="lg:px-2 lg:py-3">
                  <Badge status={session.status} label={formatSessionStatus(session.status)} />
                </td>
                <td className="min-w-0 lg:px-2 lg:py-3">
                  <div className="space-y-1">
                    <Progress value={progressPct} aria-label={`Stage progress for ${channelLabel}`} />
                    <p className="numeric text-xs text-muted">
                      {session.processed_segments}/{session.total_segments} segments ({session.processed_minutes.toFixed(1)} min)
                    </p>
                  </div>
                </td>
                <td className="numeric text-xs lg:px-2 lg:py-3">
                  <span>{durationLabel(session.duration_sec)}</span>
                  <span className="block text-muted">
                    {session.clip_count} {session.clip_count === 1 ? 'short' : 'shorts'}
                  </span>
                </td>
                <td className="numeric text-xs text-muted lg:px-2 lg:py-3">{dateLabel(session.started_at)}</td>
                <td className="col-span-2 flex justify-end gap-1 lg:table-cell lg:py-3 lg:pl-2 lg:text-right">
                  <Button asChild variant="ghost" className="min-h-11 min-w-11 px-2">
                    <Link aria-label={`Open ${channelLabel}`} to={`/sessions/${session.session_id}`}>
                      <ArrowUpRight size={17} />
                    </Link>
                  </Button>
                  {canStop && (
                    <Button
                      type="button"
                      variant="outline"
                      className="min-h-11 min-w-11 px-2"
                      aria-label="Stop session"
                      data-testid="stop-session-btn"
                      title={`Stop ${channelLabel}`}
                      disabled={busy}
                      onClick={() => onStop(session)}
                    >
                      <Square size={15} />
                    </Button>
                  )}
                  <Button
                    type="button"
                    variant="danger"
                    className="min-h-11 min-w-11 px-2"
                    aria-label="Delete session"
                    data-testid="delete-session-btn"
                    title={canDelete ? `Delete ${channelLabel}` : 'Available once session finishes'}
                    disabled={busy || !canDelete}
                    onClick={() => onDelete(session)}
                  >
                    <Trash2 size={17} />
                  </Button>
                </td>
              </tr>
            );
          })}
          {loadingMore && (
            <TableRowsSkeleton asTableRows rows={2} columns={6} label="Loading more sessions..." />
          )}
        </tbody>
      </table>
      </div>
      {!sessions.length && (
        pending ? (
          <TableRowsSkeleton rows={5} columns={5} label="Loading sessions..." />
        ) : (
          <p className="rounded-lg bg-canvas p-5 text-center text-sm text-muted">
            {emptyMessage ?? 'No sessions yet. Add a watched channel or import an existing video.'}
          </p>
        )
      )}
      {sessions.length > 0 && (hasMore || countLabel) && (
        <div className="flex flex-wrap items-center justify-between gap-3 border-t border-line pt-3">
          <span className="numeric text-xs text-muted">
            {countLabel ?? `Showing ${sessions.length} sessions`}
          </span>
          {hasMore && onLoadMore && (
            <Button
              type="button"
              variant="outline"
              data-testid="load-more-sessions"
              disabled={loadingMore}
              onClick={onLoadMore}
              className="min-h-11"
            >
              {loadingMore ? 'Loading more...' : 'Load more'}
            </Button>
          )}
        </div>
      )}
    </Card>
  );
}
