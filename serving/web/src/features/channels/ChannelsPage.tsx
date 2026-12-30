import { Users } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type { ChannelCreatePayload, ChannelSummary, ChannelUpdatePayload } from '../../shared/api/types';
import { Button } from '../../shared/ui/button';
import { BulkChannelModal } from './BulkChannelModal';
import { ChannelWatchlistPanel } from './ChannelWatchlistPanel';
import { CollectorConcurrencyControl } from './CollectorConcurrencyControl';

export function ChannelsPage({ channelRefreshVersion = 0 }: { channelRefreshVersion?: number }) {
  const [channels, setChannels] = useState<ChannelSummary[]>([]);
  const [pending, setPending] = useState(true);
  const [error, setError] = useState('');
  const [actionError, setActionError] = useState('');
  const [busyChannelId, setBusyChannelId] = useState<string | null>(null);
  const [bulkModalOpen, setBulkModalOpen] = useState(false);
  const [localRev, setLocalRev] = useState(0);

  const reload = useCallback(() => setLocalRev(v => v + 1), []);

  useEffect(() => {
    const controller = new AbortController();
    api
      .channels(controller.signal)
      .then(result => {
        if (!controller.signal.aborted) {
          setChannels(result);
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
  }, [channelRefreshVersion, localRev]);

  async function addChannel(payload: ChannelCreatePayload) {
    const created = await api.createChannel(payload);
    setChannels(current => [created, ...current]);
    setActionError('');
  }

  async function updateChannel(channel: ChannelSummary, patch: ChannelUpdatePayload) {
    setBusyChannelId(channel.channel_id);
    setActionError('');
    try {
      const updated = await api.updateChannel(channel.channel_id, patch);
      setChannels(current => current.map(item => (item.channel_id === updated.channel_id ? updated : item)));
    } catch (reason) {
      setActionError(errorMessage(reason));
    } finally {
      setBusyChannelId(null);
    }
  }

  async function toggleChannel(channel: ChannelSummary) {
    await updateChannel(channel, { enabled: !channel.enabled });
  }

  async function removeChannel(channel: ChannelSummary) {
    setBusyChannelId(channel.channel_id);
    setActionError('');
    try {
      await api.deleteChannel(channel.channel_id);
      setChannels(current => current.filter(item => item.channel_id !== channel.channel_id));
    } catch (reason) {
      setActionError(errorMessage(reason));
    } finally {
      setBusyChannelId(null);
    }
  }

  return (
    <div className="page-stack">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="page-heading">
          <p className="eyebrow">Livestream Extraction</p>
          <h1>Watched Channels</h1>
          <p className="mt-1 text-sm text-muted">
            Configure monitored TikTok channels, recording priorities, channel groups, and simultaneous recording caps.
          </p>
        </div>
        <Button type="button" data-testid="open-bulk-channels-btn" onClick={() => setBulkModalOpen(true)}>
          <Users size={16} aria-hidden="true" />
          Bulk Add
        </Button>
      </div>

      <CollectorConcurrencyControl />

      {(error || actionError) && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error || actionError}
        </p>
      )}

      <ChannelWatchlistPanel
        channels={channels}
        pending={pending}
        busyChannelId={busyChannelId}
        onAdd={addChannel}
        onToggle={toggleChannel}
        onUpdateChannel={updateChannel}
        onDelete={removeChannel}
      />

      <BulkChannelModal open={bulkModalOpen} onClose={() => setBulkModalOpen(false)} onCompleted={reload} />
    </div>
  );
}
