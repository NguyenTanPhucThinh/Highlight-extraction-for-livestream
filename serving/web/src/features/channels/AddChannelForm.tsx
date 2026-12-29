import { Plus } from 'lucide-react';
import { useState, type FormEvent } from 'react';
import { errorMessage } from '../../shared/api/client';
import type { ChannelCreatePayload } from '../../shared/api/types';
import { Button } from '../../shared/ui/button';

export function AddChannelForm({
  onAdd,
  disabled = false,
}: {
  onAdd: (payload: ChannelCreatePayload) => Promise<void>;
  disabled?: boolean;
}) {
  const [uniqueId, setUniqueId] = useState('');
  const [displayName, setDisplayName] = useState('');
  const [pollInterval, setPollInterval] = useState(30);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const trimmed = uniqueId.trim();
    if (!trimmed) {
      setError('Enter a TikTok @username or LIVE URL.');
      return;
    }
    setSubmitting(true);
    setError('');
    try {
      await onAdd({
        unique_id: trimmed,
        display_name: displayName.trim() || undefined,
        poll_interval_sec: pollInterval,
        enabled: true,
      });
      setUniqueId('');
      setDisplayName('');
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <form
      data-testid="add-channel-form"
      aria-label="Add TikTok channel"
      className="grid gap-3 sm:grid-cols-[minmax(0,2fr)_minmax(0,1.5fr)_7rem_auto]"
      onSubmit={event => void handleSubmit(event)}
    >
      <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
        TikTok @handle or LIVE URL
        <input
          className="field min-w-0"
          type="text"
          name="unique_id"
          placeholder="@shop_live or tiktok.com/@shop_live/live"
          value={uniqueId}
          onChange={event => setUniqueId(event.target.value)}
          disabled={disabled || submitting}
          required
        />
      </label>
      <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
        Display name
        <input
          className="field min-w-0"
          type="text"
          name="display_name"
          placeholder="Optional label"
          value={displayName}
          onChange={event => setDisplayName(event.target.value)}
          disabled={disabled || submitting}
        />
      </label>
      <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
        Poll (s)
        <input
          className="field numeric min-w-0"
          type="number"
          name="poll_interval_sec"
          min={5}
          max={86400}
          value={pollInterval}
          onChange={event => setPollInterval(Math.max(5, Number(event.target.value) || 30))}
          disabled={disabled || submitting}
        />
      </label>
      <div className="flex items-end">
        <Button type="submit" className="w-full sm:w-auto" disabled={disabled || submitting}>
          <Plus size={16} aria-hidden="true" />
          {submitting ? 'Adding…' : 'Add channel'}
        </Button>
      </div>
      {error && (
        <p role="alert" className="col-span-full rounded-lg bg-red-50 px-3 py-2 text-xs text-red-800">
          {error}
        </p>
      )}
    </form>
  );
}
