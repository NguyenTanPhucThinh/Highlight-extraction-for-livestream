import { Download, ExternalLink, Film, Folder, SlidersHorizontal } from 'lucide-react';
import { useState } from 'react';
import { Link } from 'react-router-dom';
import { apiUrl } from '../../shared/api/client';
import type { LibrarySessionSummary } from '../../shared/api/types';
import { dateLabel, durationLabel, formatSessionStatus } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { CardGridSkeleton, TableRowsSkeleton } from '../../shared/ui/skeleton';

function SessionCoverThumb({ url, alt }: { url: string | null; alt: string }) {
  const [failed, setFailed] = useState(false);

  if (!url || failed) {
    return (
      <div className="grid size-20 shrink-0 place-items-center rounded-lg border border-line bg-slate-100 text-muted">
        <Film size={22} aria-hidden="true" />
      </div>
    );
  }

  return (
    <img
      src={apiUrl(url)}
      alt={alt}
      onError={() => setFailed(true)}
      className="size-20 shrink-0 rounded-lg border border-line object-cover"
    />
  );
}

export function SessionFolderList({
  sessions,
  pending,
  hasMore = false,
  loadingMore = false,
  onLoadMore,
  viewMode = 'list',
  onSelectSession,
  onDirectDownloadSession,
  onOpenSessionOptions,
}: {
  sessions: LibrarySessionSummary[];
  pending: boolean;
  hasMore?: boolean;
  loadingMore?: boolean;
  onLoadMore?: () => void;
  viewMode?: 'list' | 'grid';
  onSelectSession: (session: LibrarySessionSummary) => void;
  onDirectDownloadSession: (session: LibrarySessionSummary) => void;
  onOpenSessionOptions: (session: LibrarySessionSummary) => void;
}) {
  if (pending) {
    return viewMode === 'grid' ? (
      <CardGridSkeleton cards={4} columnsClassName="md:grid-cols-2" label="Loading sessions..." />
    ) : (
      <TableRowsSkeleton rows={4} columns={6} label="Loading sessions..." />
    );
  }

  if (sessions.length === 0) {
    return (
      <Card>
        <p className="rounded-lg bg-canvas p-6 text-center text-sm text-muted">
          No sessions recorded for this folder yet.
        </p>
      </Card>
    );
  }

  if (viewMode === 'list') {
    return (
      <div className="space-y-3">
        <p className="numeric text-xs font-medium text-muted">Showing {sessions.length} sessions</p>
        <div
          data-testid="library-session-list"
          className="overflow-hidden rounded-xl border border-line bg-surface shadow-xs"
        >
          <table className="w-full text-left text-sm">
            <thead className="hidden border-b border-line bg-canvas/80 text-xs font-semibold uppercase tracking-wide text-muted md:table-header-group">
              <tr>
                <th className="px-4 py-3">Name</th>
                <th className="px-4 py-3">Duration</th>
                <th className="px-4 py-3">Contents</th>
                <th className="px-4 py-3">Top Product</th>
                <th className="px-4 py-3">Last Modified</th>
                <th className="px-4 py-3 text-right">Actions</th>
              </tr>
            </thead>
            <tbody className="block divide-y divide-line md:table-row-group">
            {sessions.map(session => {
              const title = session.room_title?.trim() || dateLabel(session.started_at);
              return (
                <tr
                  key={session.session_id}
                  onClick={() => onSelectSession(session)}
                  className="block cursor-pointer px-3.5 py-3 transition-colors hover:bg-slate-50/80 md:table-row md:p-0"
                >
                  <td className="block min-w-0 md:table-cell md:px-4 md:py-3">
                    <div className="flex min-w-0 items-center justify-between gap-2">
                      <button
                        type="button"
                        data-testid={`session-folder-${session.session_id}`}
                        onClick={event => {
                          event.stopPropagation();
                          onSelectSession(session);
                        }}
                        className="group flex min-h-11 min-w-0 items-center gap-2.5 text-left"
                      >
                        <span className="grid size-9 shrink-0 place-items-center rounded-lg bg-blue-50 text-accent">
                          <Folder size={18} aria-hidden="true" />
                        </span>
                        <span className="min-w-0">
                          <span className="block truncate font-semibold text-ink group-hover:text-accent">
                            {title}
                          </span>
                          <span className="block text-xs text-muted">
                            {session.source_mode === 'live' ? 'Live Capture' : 'Uploaded Video'}
                          </span>
                        </span>
                      </button>

                      <Badge status={session.status} label={formatSessionStatus(session.status)} />
                    </div>
                  </td>

                  <td className="mt-1 inline-block pr-3 text-xs text-muted md:mt-0 md:table-cell md:px-4 md:py-3 md:text-sm">
                    <span className="numeric">{durationLabel(session.duration_sec)}</span>
                  </td>

                  <td className="mt-1 inline-block pr-3 text-xs text-muted md:mt-0 md:table-cell md:px-4 md:py-3 md:text-sm">
                    <span className="numeric font-medium text-ink">{session.clip_count}</span>{' '}
                    short{session.clip_count === 1 ? '' : 's'} ·{' '}
                    <span className="numeric font-medium text-ready">{session.approved_count}</span> approved
                  </td>

                  <td className="mt-0.5 block truncate text-xs text-muted md:mt-0 md:max-w-[14rem] md:table-cell md:px-4 md:py-3 md:text-sm">
                    {session.top_product_name ? (
                      <span className="font-medium text-ink">{session.top_product_name}</span>
                    ) : (
                      <span>-</span>
                    )}
                  </td>

                  <td className="mt-0.5 block text-xs text-muted md:mt-0 md:table-cell md:px-4 md:py-3">
                    {dateLabel(session.started_at)}
                  </td>

                  <td
                    className="mt-2 block md:mt-0 md:table-cell md:px-4 md:py-2.5 md:text-right"
                    onClick={event => event.stopPropagation()}
                  >
                    <div className="flex items-center justify-end gap-1">
                      {session.clip_count > 0 && (
                        <>
                          <Button
                            type="button"
                            variant="ghost"
                            aria-label={`Download ${title} ZIP`}
                            title="Download ZIP"
                            className="min-h-11 min-w-11 px-2 text-ink"
                            onClick={event => {
                              event.stopPropagation();
                              onDirectDownloadSession(session);
                            }}
                          >
                            <Download size={16} aria-hidden="true" />
                          </Button>
                          <Button
                            type="button"
                            variant="ghost"
                            aria-label={`Export options for ${title}`}
                            title="Download options"
                            className="min-h-11 min-w-11 px-2"
                            onClick={event => {
                              event.stopPropagation();
                              onOpenSessionOptions(session);
                            }}
                          >
                            <SlidersHorizontal size={15} aria-hidden="true" />
                          </Button>
                        </>
                      )}
                      <Button asChild variant="ghost" className="min-h-11 min-w-11 px-2">
                        <Link
                          to={`/sessions/${session.session_id}`}
                          aria-label={`Open session ${title}`}
                          title="Open session"
                          onClick={event => event.stopPropagation()}
                        >
                          <ExternalLink size={15} aria-hidden="true" />
                        </Link>
                      </Button>
                    </div>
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
        {hasMore && onLoadMore && (
          <div className="flex justify-end">
            <Button
              type="button"
              variant="outline"
              data-testid="load-more-library-sessions"
              disabled={loadingMore}
              onClick={onLoadMore}
              className="min-h-11"
            >
              {loadingMore ? 'Loading more...' : 'Load more'}
            </Button>
          </div>
        )}
      </div>
    );
  }

  return (
    <div className="space-y-3">
      <p className="numeric text-xs font-medium text-muted">Showing {sessions.length} sessions</p>
      <div data-testid="library-session-grid" className="grid gap-3 md:grid-cols-2">
      {sessions.map(session => {
        const title = session.room_title?.trim() || dateLabel(session.started_at);
        return (
          <Card key={session.session_id} className="flex flex-col justify-between gap-3">
            <div className="flex min-w-0 items-start gap-3">
              <SessionCoverThumb url={session.cover_thumbnail_url} alt={title} />
              <div className="min-w-0 flex-1 space-y-1.5">
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <Badge status={session.status} label={formatSessionStatus(session.status)} />
                  <span className="text-xs text-muted">
                    {session.source_mode === 'live' ? 'Live Capture' : 'Uploaded Video'}
                  </span>
                </div>
                <button
                  type="button"
                  data-testid={`session-folder-${session.session_id}`}
                  onClick={() => onSelectSession(session)}
                  className="block min-h-11 w-full text-left font-semibold text-ink hover:text-accent"
                >
                  <span className="line-clamp-2 [overflow-wrap:anywhere]">{title}</span>
                </button>
                <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-xs text-muted">
                  <span>{dateLabel(session.started_at)}</span>
                  <span className="numeric">{durationLabel(session.duration_sec)}</span>
                  <span className="numeric">{session.clip_count} shorts</span>
                  <span className="numeric text-ready">{session.approved_count} approved</span>
                </div>
                {session.top_product_name && (
                  <p className="truncate text-xs font-medium text-ink">Top product: {session.top_product_name}</p>
                )}
              </div>
            </div>

            <div className="flex flex-wrap items-center justify-between gap-2 border-t border-line pt-3">
              <div className="flex items-center gap-1">
                <Button type="button" variant="outline" onClick={() => onSelectSession(session)}>
                  Open Shorts ({session.clip_count})
                </Button>
                <Button asChild variant="ghost" className="min-h-11 min-w-11 px-2">
                  <Link
                    to={`/sessions/${session.session_id}`}
                    aria-label={`Open session ${title}`}
                    title="Open session"
                  >
                    <ExternalLink size={15} aria-hidden="true" />
                  </Link>
                </Button>
              </div>
              {session.clip_count > 0 && (
                <div className="flex items-center gap-1">
                  <Button
                    type="button"
                    variant="ghost"
                    aria-label={`Download ${title} ZIP`}
                    onClick={() => onDirectDownloadSession(session)}
                  >
                    <Download size={15} aria-hidden="true" />
                    Download ZIP
                  </Button>
                  <Button
                    type="button"
                    variant="ghost"
                    aria-label={`Export options for ${title}`}
                    title="Download options"
                    className="min-h-11 min-w-11 px-2"
                    onClick={() => onOpenSessionOptions(session)}
                  >
                    <SlidersHorizontal size={15} aria-hidden="true" />
                  </Button>
                </div>
              )}
            </div>
          </Card>
        );
      })}
      </div>
      {loadingMore && (
        <CardGridSkeleton cards={2} columnsClassName="md:grid-cols-2" label="Loading more sessions..." />
      )}
      {hasMore && onLoadMore && (
        <div className="flex justify-end">
          <Button
            type="button"
            variant="outline"
            data-testid="load-more-library-sessions"
            disabled={loadingMore}
            onClick={onLoadMore}
            className="min-h-11"
          >
            {loadingMore ? 'Loading more...' : 'Load more'}
          </Button>
        </div>
      )}
    </div>
  );
}
