import { Archive, Film } from 'lucide-react';
import { useState } from 'react';
import { apiUrl } from '../../shared/api/client';
import type { LibrarySessionSummary } from '../../shared/api/types';
import { dateLabel, durationLabel, formatSessionStatus } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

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
  onSelectSession,
  onExportSession,
}: {
  sessions: LibrarySessionSummary[];
  pending: boolean;
  onSelectSession: (session: LibrarySessionSummary) => void;
  onExportSession: (session: LibrarySessionSummary) => void;
}) {
  if (pending) {
    return (
      <Card>
        <p role="status" className="text-sm text-muted">
          Loading sessions...
        </p>
      </Card>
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

  return (
    <div data-testid="library-session-list" className="grid gap-3 md:grid-cols-2">
      {sessions.map(session => {
        const title = session.room_title?.trim() || 'Untitled livestream';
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
              <Button type="button" variant="outline" onClick={() => onSelectSession(session)}>
                Open Shorts ({session.clip_count})
              </Button>
              {session.clip_count > 0 && (
                <Button type="button" variant="ghost" onClick={() => onExportSession(session)}>
                  <Archive size={15} aria-hidden="true" />
                  Export Session (.zip)
                </Button>
              )}
            </div>
          </Card>
        );
      })}
    </div>
  );
}
