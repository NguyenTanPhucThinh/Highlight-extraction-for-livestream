import { useState, type FormEvent } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type { BulkChannelsResponse, BulkConflictMode, ChannelPriority } from '../../shared/api/types';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Modal } from '../../shared/ui/modal';

export function BulkChannelModal({
  open,
  onClose,
  onCompleted,
}: {
  open: boolean;
  onClose: () => void;
  onCompleted: () => void;
}) {
  const [rawLines, setRawLines] = useState('');
  const [priority, setPriority] = useState<ChannelPriority>('normal');
  const [groupName, setGroupName] = useState('');
  const [pollInterval, setPollInterval] = useState(30);
  const [onConflict, setOnConflict] = useState<BulkConflictMode>('skip');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');
  const [result, setResult] = useState<BulkChannelsResponse | null>(null);

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const lines = rawLines
      .split(/\r?\n/)
      .map(line => line.trim())
      .filter(Boolean);
    if (!lines.length) {
      setError('Enter at least one TikTok @handle or LIVE URL.');
      return;
    }

    setSubmitting(true);
    setError('');
    try {
      const response = await api.bulkAddChannels({
        items: lines.map(unique_id => ({ unique_id })),
        priority,
        group_name: groupName.trim() || null,
        poll_interval_sec: pollInterval,
        enabled: true,
        on_conflict: onConflict,
      });
      setResult(response);
      if (response.created_count > 0 || response.updated_count > 0) {
        onCompleted();
      }
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setSubmitting(false);
    }
  }

  function handleClose() {
    setError('');
    onClose();
  }

  return (
    <Modal
      open={open}
      onClose={handleClose}
      title="Bulk Add Channels"
      description="Paste one TikTok @handle or LIVE URL per line to monitor multiple channels at once."
      dataTestId="bulk-channels-modal"
    >
      <form className="space-y-4" onSubmit={event => void handleSubmit(event)}>
        <label className="grid gap-1 text-xs font-medium text-muted">
          Channel handles or LIVE URLs (one per line)
          <textarea
            className="min-h-32 w-full rounded-lg border border-line bg-surface p-3 text-sm text-ink"
            placeholder={'@shop_alpha\nhttps://www.tiktok.com/@shop_beta/live'}
            value={rawLines}
            onChange={event => setRawLines(event.target.value)}
            disabled={submitting}
          />
        </label>

        <div className="grid gap-3 sm:grid-cols-4">
          <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
            Shared priority
            <select
              className="field min-w-0"
              value={priority}
              onChange={event => setPriority(event.target.value as ChannelPriority)}
              disabled={submitting}
            >
              <option value="high">High</option>
              <option value="normal">Normal</option>
              <option value="low">Low</option>
            </select>
          </label>
          <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
            Shared group
            <input
              className="field min-w-0"
              type="text"
              placeholder="e.g. beauty"
              value={groupName}
              onChange={event => setGroupName(event.target.value)}
              disabled={submitting}
            />
          </label>
          <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
            Poll interval (s)
            <input
              className="field numeric min-w-0"
              type="number"
              min={5}
              max={86400}
              value={pollInterval}
              onChange={event => setPollInterval(Math.max(5, Number(event.target.value) || 30))}
              disabled={submitting}
            />
          </label>
          <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
            If already watched
            <select
              className="field min-w-0"
              value={onConflict}
              onChange={event => setOnConflict(event.target.value as BulkConflictMode)}
              disabled={submitting}
            >
              <option value="skip">Skip existing</option>
              <option value="update">Update existing</option>
            </select>
          </label>
        </div>

        {error && (
          <p role="alert" className="rounded-lg bg-red-50 px-3 py-2 text-xs text-red-800">
            {error}
          </p>
        )}

        <div className="flex flex-wrap justify-end gap-2">
          <Button type="button" variant="outline" onClick={handleClose} disabled={submitting}>
            Close
          </Button>
          <Button type="submit" disabled={submitting}>
            {submitting ? 'Importing...' : 'Import Channels'}
          </Button>
        </div>
      </form>

      {result && (
        <div className="mt-5 space-y-3 border-t border-line pt-4" data-testid="bulk-channels-results">
          <div className="flex flex-wrap gap-2 text-xs font-semibold">
            <span className="rounded-full bg-green-50 px-2.5 py-1 text-green-800">
              Created: {result.created_count}
            </span>
            <span className="rounded-full bg-blue-50 px-2.5 py-1 text-blue-800">
              Updated: {result.updated_count}
            </span>
            <span className="rounded-full bg-slate-100 px-2.5 py-1 text-slate-700">
              Skipped: {result.skipped_count}
            </span>
            <span className="rounded-full bg-red-50 px-2.5 py-1 text-red-800">
              Invalid: {result.invalid_count}
            </span>
          </div>

          <ul className="divide-y divide-line rounded-lg border border-line text-xs">
            {result.results.map((item, idx) => (
              <li key={`${item.input}-${idx}`} className="flex flex-wrap items-center justify-between gap-2 px-3 py-2">
                <div className="min-w-0">
                  <p className="font-medium text-ink [overflow-wrap:anywhere]">{item.input}</p>
                  {item.error && <p className="text-red-700">{item.error}</p>}
                </div>
                <Badge
                  status={
                    item.status === 'created'
                      ? 'READY'
                      : item.status === 'updated'
                        ? 'learned'
                        : item.status === 'invalid'
                          ? 'FAILED'
                          : 'OFFLINE'
                  }
                  label={item.status}
                />
              </li>
            ))}
          </ul>
        </div>
      )}
    </Modal>
  );
}
