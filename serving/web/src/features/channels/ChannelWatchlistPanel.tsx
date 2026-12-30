import { Pause, Play, Radio, Trash2 } from 'lucide-react';
import { useState } from 'react';
import type {
  ChannelCreatePayload,
  ChannelPriority,
  ChannelSummary,
  ChannelUpdatePayload,
} from '../../shared/api/types';
import { formatSkipReason } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { TableRowsSkeleton } from '../../shared/ui/skeleton';
import { AddChannelForm } from './AddChannelForm';

export function ChannelWatchlistPanel({
  channels,
  pending,
  busyChannelId,
  onAdd,
  onToggle,
  onUpdateChannel,
  onDelete,
}: {
  channels: ChannelSummary[];
  pending: boolean;
  busyChannelId: string | null;
  onAdd: (payload: ChannelCreatePayload) => Promise<void>;
  onToggle: (channel: ChannelSummary) => Promise<void>;
  onUpdateChannel?: (channel: ChannelSummary, patch: ChannelUpdatePayload) => Promise<void>;
  onDelete: (channel: ChannelSummary) => Promise<void>;
}) {
  const [groupFilter, setGroupFilter] = useState('all');
  const [priorityFilter, setPriorityFilter] = useState<'all' | ChannelPriority>('all');
  const [editingGroupId, setEditingGroupId] = useState<string | null>(null);
  const [groupDraft, setGroupDraft] = useState('');

  const groupNames = Array.from(
    new Set(channels.map(item => item.group_name).filter((name): name is string => Boolean(name && name.trim()))),
  ).sort((a, b) => a.localeCompare(b));

  const visibleChannels = channels.filter(channel => {
    if (groupFilter !== 'all') {
      if (groupFilter === '__none__' && channel.group_name) return false;
      if (groupFilter !== '__none__' && channel.group_name !== groupFilter) return false;
    }
    if (priorityFilter !== 'all' && channel.priority !== priorityFilter) {
      return false;
    }
    return true;
  });

  async function saveGroupDraft(channel: ChannelSummary) {
    if (!onUpdateChannel) return;
    await onUpdateChannel(channel, { group_name: groupDraft.trim() || null });
    setEditingGroupId(null);
  }

  return (
    <Card className="space-y-4" aria-labelledby="watchlist-heading">
      <div className="surface-heading">
        <div>
          <h2 id="watchlist-heading">Channel watchlist</h2>
          <p className="text-sm text-muted">
            Channels are monitored automatically and recorded based on priority and concurrency settings.
          </p>
        </div>
        <span className="numeric inline-flex items-center gap-1.5 text-xs font-medium text-muted">
          <Radio size={14} aria-hidden="true" className="text-accent" />
          {channels.filter(item => item.enabled).length} active
        </span>
      </div>

      <AddChannelForm onAdd={onAdd} />

      {channels.length > 0 && (
        <div className="flex flex-wrap items-center gap-3 border-t border-line pt-3">
          <label className="flex items-center gap-2 text-xs font-medium text-muted">
            Group
            <select
              aria-label="Filter by group"
              className="field min-w-36"
              value={groupFilter}
              onChange={event => setGroupFilter(event.target.value)}
            >
              <option value="all">All groups</option>
              <option value="__none__">Ungrouped</option>
              {groupNames.map(group => (
                <option key={group} value={group}>
                  {group}
                </option>
              ))}
            </select>
          </label>
          <label className="flex items-center gap-2 text-xs font-medium text-muted">
            Priority
            <select
              aria-label="Filter by priority"
              className="field min-w-32"
              value={priorityFilter}
              onChange={event => setPriorityFilter(event.target.value as 'all' | ChannelPriority)}
            >
              <option value="all">All priorities</option>
              <option value="high">High</option>
              <option value="normal">Normal</option>
              <option value="low">Low</option>
            </select>
          </label>
        </div>
      )}

      {visibleChannels.length ? (
        <ul aria-label="Watched TikTok channels" className="divide-y divide-line rounded-lg border border-line">
          {visibleChannels.map(channel => {
            const busy = busyChannelId === channel.channel_id;
            const skipReasonLabel = formatSkipReason(channel.skip_reason, channel.live_status, channel.enabled);
            const showSkipBadge = Boolean(channel.skip_reason) || !channel.enabled || channel.live_status === 'ERROR';

            return (
              <li
                key={channel.channel_id}
                data-testid="channel-row"
                aria-label={`@${channel.unique_id}`}
                className="flex flex-wrap items-center justify-between gap-3 px-3 py-3 text-sm"
              >
                <div className="min-w-0 flex-1 space-y-1.5">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="font-semibold [overflow-wrap:anywhere]">@{channel.unique_id}</span>
                    {channel.display_name && (
                      <span className="text-xs text-muted [overflow-wrap:anywhere]">{channel.display_name}</span>
                    )}
                    <Badge status={channel.live_status} />
                    <Badge status={channel.priority} />
                    {channel.group_name && (
                      <span className="rounded-full bg-slate-100 px-2 py-0.5 text-xs font-medium text-slate-700">
                        {channel.group_name}
                      </span>
                    )}
                    {showSkipBadge && skipReasonLabel && (
                      <Badge
                        status={channel.live_status === 'ERROR' ? 'ERROR' : 'OFFLINE'}
                        label={skipReasonLabel}
                        data-testid="channel-skip-badge"
                      />
                    )}
                  </div>

                  <p className="numeric text-xs text-muted">
                    Poll every {channel.poll_interval_sec}s
                    {channel.last_error ? ` - Last error: ${channel.last_error}` : ''}
                  </p>

                  {onUpdateChannel && (
                    <div className="flex flex-wrap items-center gap-2 pt-0.5">
                      <label className="flex items-center gap-1.5 text-xs text-muted">
                        Priority
                        <select
                          aria-label={`Priority for @${channel.unique_id}`}
                          className="min-h-11 rounded-md border border-line bg-surface px-2 text-xs text-ink"
                          value={channel.priority}
                          disabled={busy}
                          onChange={event =>
                            void onUpdateChannel(channel, { priority: event.target.value as ChannelPriority })
                          }
                        >
                          <option value="high">High</option>
                          <option value="normal">Normal</option>
                          <option value="low">Low</option>
                        </select>
                      </label>

                      {editingGroupId === channel.channel_id ? (
                        <form
                          className="flex flex-wrap items-center gap-1.5"
                          onSubmit={event => {
                            event.preventDefault();
                            void saveGroupDraft(channel);
                          }}
                        >
                          <input
                            type="text"
                            aria-label={`Edit group for @${channel.unique_id}`}
                            className="min-h-11 w-32 rounded-md border border-line bg-surface px-2 text-xs text-ink"
                            placeholder="Group name"
                            value={groupDraft}
                            onChange={event => setGroupDraft(event.target.value)}
                            disabled={busy}
                          />
                          <Button type="submit" variant="outline" className="min-h-11 px-2.5 text-xs" disabled={busy}>
                            Save
                          </Button>
                          <Button
                            type="button"
                            variant="ghost"
                            className="min-h-11 px-2.5 text-xs"
                            onClick={() => setEditingGroupId(null)}
                          >
                            Cancel
                          </Button>
                        </form>
                      ) : (
                        <Button
                          type="button"
                          variant="ghost"
                          className="min-h-11 px-2 text-xs"
                          disabled={busy}
                          onClick={() => {
                            setEditingGroupId(channel.channel_id);
                            setGroupDraft(channel.group_name ?? '');
                          }}
                        >
                          {channel.group_name ? `Edit group (${channel.group_name})` : 'Assign group'}
                        </Button>
                      )}
                    </div>
                  )}
                </div>

                <div className="flex shrink-0 items-center gap-1">
                  <Button
                    type="button"
                    variant="outline"
                    className="min-h-11 min-w-11 px-2.5"
                    aria-label={channel.enabled ? `Pause @${channel.unique_id}` : `Enable @${channel.unique_id}`}
                    disabled={busy}
                    onClick={() => void onToggle(channel)}
                  >
                    {channel.enabled ? <Pause size={15} aria-hidden="true" /> : <Play size={15} aria-hidden="true" />}
                  </Button>
                  <Button
                    type="button"
                    variant="danger"
                    className="min-h-11 min-w-11 px-2.5"
                    aria-label={`Remove @${channel.unique_id}`}
                    disabled={busy}
                    onClick={() => void onDelete(channel)}
                  >
                    <Trash2 size={15} aria-hidden="true" />
                  </Button>
                </div>
              </li>
            );
          })}
        </ul>
      ) : pending ? (
        <TableRowsSkeleton rows={4} columns={3} label="Loading watchlist..." />
      ) : (
        <p className="rounded-lg bg-canvas p-4 text-center text-sm text-muted">
          {channels.length
            ? 'No channels match the selected group or priority filter.'
            : 'No watched channels yet. Add a TikTok @handle above.'}
        </p>
      )}
    </Card>
  );
}
