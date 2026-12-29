import { Pause, Play, Radio, Trash2 } from 'lucide-react';
import type { ChannelCreatePayload, ChannelSummary } from '../../shared/api/types';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { AddChannelForm } from './AddChannelForm';

export function ChannelWatchlistPanel({
  channels,
  pending,
  busyChannelId,
  onAdd,
  onToggle,
  onDelete,
}: {
  channels: ChannelSummary[];
  pending: boolean;
  busyChannelId: string | null;
  onAdd: (payload: ChannelCreatePayload) => Promise<void>;
  onToggle: (channel: ChannelSummary) => Promise<void>;
  onDelete: (channel: ChannelSummary) => Promise<void>;
}) {
  return (
    <Card className="space-y-4" aria-labelledby="watchlist-heading">
      <div className="surface-heading">
        <div>
          <h2 id="watchlist-heading">Channel watchlist</h2>
          <p className="text-sm text-muted">
            Watched TikTok accounts leased automatically via PostgreSQL SKIP LOCKED.
          </p>
        </div>
        <span className="numeric inline-flex items-center gap-1.5 text-xs font-medium text-muted">
          <Radio size={14} aria-hidden="true" className="text-accent" />
          {channels.filter(item => item.enabled).length} active
        </span>
      </div>

      <AddChannelForm onAdd={onAdd} />

      {channels.length ? (
        <ul aria-label="Watched TikTok channels" className="divide-y divide-line rounded-lg border border-line">
          {channels.map(channel => {
            const busy = busyChannelId === channel.channel_id;
            return (
              <li
                key={channel.channel_id}
                data-testid="channel-row"
                aria-label={`@${channel.unique_id}`}
                className="flex flex-wrap items-center justify-between gap-3 px-3 py-2.5 text-sm"
              >
                <div className="min-w-0 flex-1 space-y-1">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="font-semibold [overflow-wrap:anywhere]">@{channel.unique_id}</span>
                    {channel.display_name && (
                      <span className="text-xs text-muted [overflow-wrap:anywhere]">{channel.display_name}</span>
                    )}
                    <Badge status={channel.live_status} />
                    {!channel.enabled && <Badge status="OFFLINE" label="paused" />}
                  </div>
                  <p className="numeric text-xs text-muted">
                    Poll every {channel.poll_interval_sec}s
                    {channel.last_error ? ` · Last error: ${channel.last_error}` : ''}
                  </p>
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
      ) : (
        <p className="rounded-lg bg-canvas p-4 text-center text-sm text-muted">
          {pending ? 'Loading watchlist…' : 'No watched channels yet. Add a TikTok @handle above.'}
        </p>
      )}
    </Card>
  );
}
