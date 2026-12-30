import { Archive, Folder, FolderOpen } from 'lucide-react';
import type { LibraryChannelSummary } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

export function ChannelFolderGrid({
  channels,
  pending,
  onSelectChannel,
  onExportChannel,
}: {
  channels: LibraryChannelSummary[];
  pending: boolean;
  onSelectChannel: (channel: LibraryChannelSummary) => void;
  onExportChannel: (channel: LibraryChannelSummary) => void;
}) {
  if (pending) {
    return (
      <Card>
        <p role="status" className="text-sm text-muted">
          Loading channels...
        </p>
      </Card>
    );
  }

  if (channels.length === 0) {
    return (
      <Card>
        <p className="rounded-lg bg-canvas p-6 text-center text-sm text-muted">
          No channels or uploaded videos in the library yet.
        </p>
      </Card>
    );
  }

  return (
    <div data-testid="library-channel-grid" className="grid gap-4 sm:grid-cols-2 lg:grid-cols-3">
      {channels.map(channel => {
        const isUnassigned = channel.channel_id === 'unassigned';
        const title = isUnassigned
          ? 'Unassigned Uploads'
          : channel.display_name || `@${channel.unique_id}`;

        return (
          <Card key={channel.channel_id} className="flex flex-col justify-between gap-4">
            <button
              type="button"
              data-testid={`channel-folder-${channel.channel_id}`}
              onClick={() => onSelectChannel(channel)}
              className="group min-h-11 space-y-3 text-left"
            >
              <div className="flex items-start justify-between gap-2">
                <div className="flex min-w-0 items-center gap-2.5">
                  <span className="grid size-10 shrink-0 place-items-center rounded-lg bg-blue-50 text-accent">
                    {isUnassigned ? <FolderOpen size={20} aria-hidden="true" /> : <Folder size={20} aria-hidden="true" />}
                  </span>
                  <div className="min-w-0">
                    <p className="truncate text-base font-semibold text-ink group-hover:text-accent">{title}</p>
                    {!isUnassigned && (
                      <p className="truncate text-xs text-muted">@{channel.unique_id}</p>
                    )}
                  </div>
                </div>
                {!isUnassigned && <Badge status={channel.live_status} />}
              </div>

              {!isUnassigned && (
                <div className="flex flex-wrap items-center gap-1.5">
                  <Badge status={channel.priority} />
                  {channel.group_name && (
                    <span className="rounded-full border border-line bg-canvas px-2 py-0.5 text-xs font-medium text-muted">
                      {channel.group_name}
                    </span>
                  )}
                </div>
              )}

              <dl className="grid grid-cols-3 gap-2 rounded-lg bg-canvas p-2.5 text-xs">
                <div>
                  <dt className="text-muted">Sessions</dt>
                  <dd className="numeric font-semibold text-ink">{channel.session_count}</dd>
                </div>
                <div>
                  <dt className="text-muted">Shorts</dt>
                  <dd className="numeric font-semibold text-ink">{channel.clip_count}</dd>
                </div>
                <div>
                  <dt className="text-muted">Approved</dt>
                  <dd className="numeric font-semibold text-ready">{channel.approved_count}</dd>
                </div>
              </dl>

              <p className="text-xs text-muted">
                Latest activity:{' '}
                {channel.latest_session_at ? dateLabel(channel.latest_session_at) : 'No sessions yet'}
              </p>
            </button>

            <div className="flex flex-wrap items-center justify-between gap-2 border-t border-line pt-3">
              <Button type="button" variant="outline" onClick={() => onSelectChannel(channel)}>
                Open Folder
              </Button>
              {!isUnassigned && channel.clip_count > 0 && (
                <Button type="button" variant="ghost" onClick={() => onExportChannel(channel)}>
                  <Archive size={15} aria-hidden="true" />
                  Export Channel (.zip)
                </Button>
              )}
            </div>
          </Card>
        );
      })}
    </div>
  );
}
