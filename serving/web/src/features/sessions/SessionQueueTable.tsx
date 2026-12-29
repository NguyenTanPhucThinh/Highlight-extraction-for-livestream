import { ArrowUpRight, Square, Trash2 } from 'lucide-react';
import { Link } from 'react-router-dom';
import type { SessionSummary } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

function sessionLabel(session: SessionSummary) {
  if (session.unique_id) return `@${session.unique_id}`;
  if (session.replay_source_ref) return session.replay_source_ref;
  return `${session.source_mode} ${session.session_id.slice(0, 8)}`;
}

export function SessionQueueTable({
  sessions,
  pending,
  busySessionId,
  onStop,
  onDelete,
}: {
  sessions: SessionSummary[];
  pending: boolean;
  busySessionId: string | null;
  onStop: (session: SessionSummary) => void;
  onDelete: (session: SessionSummary) => void;
}) {
  const activeStatuses = new Set(['RECORDING', 'STREAMING']);
  const terminalStatuses = new Set(['READY', 'PARTIAL', 'FAILED']);

  return (
    <Card className="space-y-3">
      <h2>Active and recent sessions</h2>
      <table
        aria-label="Active and recent sessions"
        data-testid="session-queue-table"
        className="block w-full text-left text-sm lg:table lg:table-fixed"
      >
        <thead className="sr-only lg:not-sr-only">
          <tr className="border-b border-line text-xs text-muted">
            {['Source', 'Status', 'Processed', 'Seeds / Clips', 'Started', 'Actions'].map((label, index) => (
              <th key={label} scope="col" className={`py-2 ${index === 0 ? 'w-[28%]' : ''}`}>
                {label}
              </th>
            ))}
          </tr>
        </thead>
        <tbody className="block lg:table-row-group">
          {sessions.map(session => {
            const label = sessionLabel(session);
            const canStop = activeStatuses.has(session.status);
            const canDelete = terminalStatuses.has(session.status);
            const busy = busySessionId !== null;
            return (
              <tr
                key={session.session_id}
                className="grid grid-cols-2 gap-x-4 gap-y-2 border-b border-line py-3 last:border-b-0 lg:table-row lg:py-0"
              >
                <th scope="row" className="col-span-2 min-w-0 text-left font-medium [overflow-wrap:anywhere] lg:py-3 lg:pr-3">
                  <Link className="underline-offset-4 hover:underline" to={`/sessions/${session.session_id}`}>
                    {label}
                  </Link>
                  <p className="text-xs font-normal text-muted">
                    {session.source_mode} · {session.ws_status.toLowerCase()}
                  </p>
                </th>
                <td className="lg:py-3">
                  <Badge status={session.status} />
                </td>
                <td className="numeric text-xs lg:py-3">
                  <span>{session.processed_minutes.toFixed(1)} min</span>
                  <span className="block text-muted">
                    {session.processed_segments}/{session.total_segments} segs
                  </span>
                </td>
                <td className="numeric text-xs lg:py-3">
                  <span>
                    {session.seed_count} seeds · {session.clip_count} clips
                  </span>
                </td>
                <td className="numeric text-xs text-muted lg:py-3">{dateLabel(session.started_at)}</td>
                <td className="col-span-2 flex justify-end gap-1 lg:table-cell lg:py-3">
                  <Button asChild variant="ghost" className="min-h-11 min-w-11 px-2">
                    <Link aria-label={`Open ${label}`} to={`/sessions/${session.session_id}`}>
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
                      title={`Stop ${label}`}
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
                    title={canDelete ? `Delete ${label}` : 'Available once session reaches READY, PARTIAL, or FAILED'}
                    disabled={busy || !canDelete}
                    onClick={() => onDelete(session)}
                  >
                    <Trash2 size={17} />
                  </Button>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
      {!sessions.length && (
        <p className="rounded-lg bg-canvas p-5 text-center text-sm text-muted">
          {pending ? 'Loading sessions…' : 'No sessions yet. Watch a live channel or launch a Live Replay above.'}
        </p>
      )}
    </Card>
  );
}
