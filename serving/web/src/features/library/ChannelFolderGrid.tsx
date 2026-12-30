import { Download, Folder, FolderOpen, SlidersHorizontal } from 'lucide-react';
import type { LibraryChannelSummary } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { CardGridSkeleton, TableRowsSkeleton } from '../../shared/ui/skeleton';

export function ChannelFolderGrid({
  channels,
  pending,
  viewMode = 'list',
  onSelectChannel,
  onDirectDownloadChannel,
  onOpenChannelOptions,
}: {
  channels: LibraryChannelSummary[];
  pending: boolean;
  viewMode?: 'list' | 'grid';
  onSelectChannel: (channel: LibraryChannelSummary) => void;
  onDirectDownloadChannel: (channel: LibraryChannelSummary) => void;
  onOpenChannelOptions: (channel: LibraryChannelSummary) => void;
}) {
  if (pending) {
    return viewMode === 'grid' ? (
      <CardGridSkeleton cards={6} label="Loading channels..." />
    ) : (
      <TableRowsSkeleton rows={4} columns={5} label="Loading channels..." />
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

  if (viewMode === 'list') {
    return (
      <div
        data-testid="library-channel-list"
        className="overflow-hidden rounded-xl border border-line bg-surface shadow-xs"
      >
        <table className="w-full text-left text-sm">
          <thead className="hidden border-b border-line bg-canvas/80 text-xs font-semibold uppercase tracking-wide text-muted md:table-header-group">
            <tr>
              <th className="px-4 py-3">Name</th>
              <th className="px-4 py-3">Group</th>
              <th className="px-4 py-3">Contents</th>
              <th className="px-4 py-3">Last Modified</th>
              <th className="px-4 py-3 text-right">Actions</th>
            </tr>
          </thead>
          <tbody className="block divide-y divide-line md:table-row-group">
            {channels.map(channel => {
              const isUnassigned = channel.channel_id === 'unassigned';
              const title = isUnassigned
                ? 'Unassigned Uploads'
                : channel.display_name || `@${channel.unique_id}`;

              return (
                <tr
                  key={channel.channel_id}
                  onClick={() => onSelectChannel(channel)}
                  className="block cursor-pointer px-3.5 py-3 transition-colors hover:bg-slate-50/80 md:table-row md:p-0"
                >
                  <td className="block min-w-0 md:table-cell md:px-4 md:py-3">
                    <div className="flex min-w-0 items-center justify-between gap-2">
                      <button
                        type="button"
                        data-testid={`channel-folder-${channel.channel_id}`}
                        onClick={event => {
                          event.stopPropagation();
                          onSelectChannel(channel);
                        }}
                        className="group flex min-h-11 min-w-0 items-center gap-2.5 text-left"
                      >
                        <span
                          className={
                            isUnassigned
                              ? 'grid size-9 shrink-0 place-items-center rounded-lg bg-slate-100 text-slate-600'
                              : 'grid size-9 shrink-0 place-items-center rounded-lg bg-amber-50 text-amber-600'
                          }
                        >
                          {isUnassigned ? (
                            <FolderOpen size={18} aria-hidden="true" />
                          ) : (
                            <Folder size={18} aria-hidden="true" />
                          )}
                        </span>
                        <span className="min-w-0">
                          <span className="block truncate font-semibold text-ink group-hover:text-accent">
                            {title}
                          </span>
                          {!isUnassigned && (
                            <span className="block truncate text-xs text-muted">@{channel.unique_id}</span>
                          )}
                        </span>
                      </button>

                      {!isUnassigned && (
                        <div className="flex shrink-0 flex-wrap items-center gap-1">
                          <Badge status={channel.live_status} />
                          <Badge status={channel.priority} />
                        </div>
                      )}
                    </div>
                  </td>

                  <td className="mt-1 inline-block pr-3 text-xs text-muted md:mt-0 md:table-cell md:px-4 md:py-3 md:text-sm">
                    {!isUnassigned && channel.group_name ? (
                      <span className="rounded-full border border-line bg-canvas px-2 py-0.5 text-xs font-medium text-muted">
                        {channel.group_name}
                      </span>
                    ) : (
                      <span className="text-muted">-</span>
                    )}
                  </td>

                  <td className="mt-1 inline-block pr-3 text-xs text-muted md:mt-0 md:table-cell md:px-4 md:py-3 md:text-sm">
                    <span className="numeric font-medium text-ink">{channel.session_count}</span>{' '}
                    session{channel.session_count === 1 ? '' : 's'} ·{' '}
                    <span className="numeric font-medium text-ink">{channel.clip_count}</span>{' '}
                    short{channel.clip_count === 1 ? '' : 's'}
                  </td>

                  <td className="mt-0.5 block text-xs text-muted md:mt-0 md:table-cell md:px-4 md:py-3">
                    {channel.latest_session_at ? dateLabel(channel.latest_session_at) : 'No sessions yet'}
                  </td>

                  <td
                    className="mt-2 block md:mt-0 md:table-cell md:px-4 md:py-2.5 md:text-right"
                    onClick={event => event.stopPropagation()}
                  >
                    <div className="flex items-center justify-end gap-1">
                      {channel.clip_count > 0 && (
                        <>
                          <Button
                            type="button"
                            variant="ghost"
                            aria-label={`Download ${title} ZIP`}
                            title="Download ZIP"
                            className="min-h-11 min-w-11 px-2 text-ink"
                            onClick={event => {
                              event.stopPropagation();
                              onDirectDownloadChannel(channel);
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
                              onOpenChannelOptions(channel);
                            }}
                          >
                            <SlidersHorizontal size={15} aria-hidden="true" />
                          </Button>
                        </>
                      )}
                    </div>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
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
                  <span
                    className={
                      isUnassigned
                        ? 'grid size-10 shrink-0 place-items-center rounded-lg bg-slate-100 text-slate-600'
                        : 'grid size-10 shrink-0 place-items-center rounded-lg bg-amber-50 text-amber-600'
                    }
                  >
                    {isUnassigned ? (
                      <FolderOpen size={20} aria-hidden="true" />
                    ) : (
                      <Folder size={20} aria-hidden="true" />
                    )}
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
              {channel.clip_count > 0 && (
                <div className="flex items-center gap-1">
                  <Button
                    type="button"
                    variant="ghost"
                    aria-label={`Download ${title} ZIP`}
                    onClick={() => onDirectDownloadChannel(channel)}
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
                    onClick={() => onOpenChannelOptions(channel)}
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
  );
}
