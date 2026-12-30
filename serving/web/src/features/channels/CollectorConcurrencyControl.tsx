import { SlidersHorizontal } from 'lucide-react';
import { useEffect, useState, type FormEvent } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type { CollectorSettings } from '../../shared/api/types';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

export function CollectorConcurrencyControl() {
  const [settings, setSettings] = useState<CollectorSettings | null>(null);
  const [capInput, setCapInput] = useState('2');
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState('');
  const [savedNotice, setSavedNotice] = useState('');

  useEffect(() => {
    const controller = new AbortController();
    api
      .getCollectorSettings(controller.signal)
      .then(result => {
        if (!controller.signal.aborted) {
          setSettings(result);
          setCapInput(String(result.max_concurrent_recordings));
          setError('');
        }
      })
      .catch(reason => {
        if (!controller.signal.aborted) setError(errorMessage(reason));
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false);
      });
    return () => controller.abort();
  }, []);

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    const parsed = Number(capInput);
    if (!Number.isInteger(parsed) || parsed < 1 || parsed > 64) {
      setError('Max concurrent recordings must be a whole number between 1 and 64.');
      return;
    }
    setSaving(true);
    setError('');
    setSavedNotice('');
    try {
      const updated = await api.updateCollectorSettings({ max_concurrent_recordings: parsed });
      setSettings(updated);
      setCapInput(String(updated.max_concurrent_recordings));
      setSavedNotice('Recording limit saved.');
    } catch (reason) {
      setError(errorMessage(reason));
    } finally {
      setSaving(false);
    }
  }

  return (
    <Card className="space-y-3" aria-label="Collector concurrency limit">
      <div className="surface-heading">
        <div className="flex items-center gap-2">
          <SlidersHorizontal size={17} className="text-accent" aria-hidden="true" />
          <h2>Simultaneous Recording Limit</h2>
        </div>
        {settings && (
          <span
            className={`rounded-full px-2.5 py-1 text-xs font-semibold ${
              settings.source === 'database' ? 'bg-blue-50 text-blue-800' : 'bg-slate-100 text-slate-700'
            }`}
          >
            {settings.source === 'database' ? 'Custom override' : 'Default'}
          </span>
        )}
      </div>

      <form className="flex flex-wrap items-end gap-3" onSubmit={event => void handleSubmit(event)}>
        <label className="grid min-w-0 gap-1 text-xs font-medium text-muted">
          Max Concurrent Recordings
          <input
            type="number"
            min={1}
            max={64}
            step={1}
            aria-label="Max Concurrent Recordings"
            data-testid="collector-concurrency-control"
            className="field numeric w-36"
            value={capInput}
            onChange={event => {
              setCapInput(event.target.value);
              setSavedNotice('');
            }}
            disabled={loading || saving}
          />
        </label>
        <Button type="submit" variant="outline" disabled={loading || saving}>
          {saving ? 'Saving...' : 'Save Limit'}
        </Button>
        <p className="text-xs text-muted">
          Higher-priority channels capture first when live channels exceed this cap (1 to 64).
        </p>
      </form>

      {error && (
        <p role="alert" className="rounded-lg bg-red-50 px-3 py-2 text-xs text-red-800">
          {error}
        </p>
      )}
      {savedNotice && (
        <p role="status" className="rounded-lg bg-green-50 px-3 py-2 text-xs text-green-800">
          {savedNotice}
        </p>
      )}
    </Card>
  );
}
