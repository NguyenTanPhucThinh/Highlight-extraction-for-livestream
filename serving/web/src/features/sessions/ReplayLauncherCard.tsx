import { Play } from 'lucide-react';
import { useState, type FormEvent } from 'react';
import { errorMessage } from '../../shared/api/client';
import type { ReplayLaunchResponse, ReplayPayload } from '../../shared/api/types';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

export function ReplayLauncherCard({
  onLaunch,
}: {
  onLaunch: (payload: ReplayPayload) => Promise<ReplayLaunchResponse>;
}) {
  const [sourcePath, setSourcePath] = useState('');
  const [eventsPath, setEventsPath] = useState('');
  const [speed, setSpeed] = useState<'1x' | '4x' | 'max'>('4x');
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState('');
  const [notice, setNotice] = useState('');

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const trimmed = sourcePath.trim();
    if (!trimmed) {
      setError('Provide a video or fixture path inside REPLAY_DATA_DIR.');
      return;
    }
    setSubmitting(true);
    setError('');
    setNotice('');
    try {
      const launched = await onLaunch({
        source_path: trimmed,
        events_path: eventsPath.trim() || undefined,
        speed,
      });
      setNotice(`Replay started (${launched.replay_source_ref})`);
      setSourcePath('');
      setEventsPath('');
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <Card className="space-y-3" aria-labelledby="replay-heading">
      <div>
        <h2 id="replay-heading">Deterministic Live Replay</h2>
        <p className="text-sm text-muted">
          Replay a recorded fixture directory or MP4 inside REPLAY_DATA_DIR through the live streaming pipeline.
        </p>
      </div>
      <form
        data-testid="replay-launcher-form"
        aria-label="Launch Live Replay"
        className="grid gap-3 sm:grid-cols-[minmax(0,2fr)_minmax(0,1.5fr)_7.5rem_auto]"
        onSubmit={event => void handleSubmit(event)}
      >
        <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
          Source path
          <input
            className="field min-w-0"
            type="text"
            name="source_path"
            placeholder="demo_fixture or shop/video.mp4"
            value={sourcePath}
            onChange={event => setSourcePath(event.target.value)}
            disabled={submitting}
            required
          />
        </label>
        <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
          Events JSONL (optional)
          <input
            className="field min-w-0"
            type="text"
            name="events_path"
            placeholder="Auto-discovered in fixture dir"
            value={eventsPath}
            onChange={event => setEventsPath(event.target.value)}
            disabled={submitting}
          />
        </label>
        <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
          Speed
          <select
            className="field min-w-0"
            name="speed"
            value={speed}
            onChange={event => setSpeed(event.target.value as '1x' | '4x' | 'max')}
            disabled={submitting}
          >
            <option value="1x">1x (Realtime)</option>
            <option value="4x">4x</option>
            <option value="max">Max</option>
          </select>
        </label>
        <div className="flex items-end">
          <Button type="submit" className="w-full sm:w-auto" disabled={submitting}>
            <Play size={16} aria-hidden="true" />
            {submitting ? 'Starting…' : 'Launch replay'}
          </Button>
        </div>
      </form>
      {error && (
        <p role="alert" className="rounded-lg bg-red-50 px-3 py-2 text-xs text-red-800">
          {error}
        </p>
      )}
      {notice && (
        <p role="status" className="rounded-lg bg-green-50 px-3 py-2 text-xs text-green-800">
          {notice}
        </p>
      )}
    </Card>
  );
}
