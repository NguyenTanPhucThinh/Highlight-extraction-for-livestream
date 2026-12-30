import { AlertTriangle, Clock, Gauge, RefreshCw } from 'lucide-react';
import { useState } from 'react';
import { errorMessage } from '../../shared/api/client';
import type { SessionProgressResponse } from '../../shared/api/types';
import { durationLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { Progress } from '../../shared/ui/progress';

const STAGE_ORDER: Array<{ key: string; label: string }> = [
  { key: 'collect', label: 'Capture & Segmenting' },
  { key: 'stt', label: 'Speech-to-Text' },
  { key: 'encode', label: 'Feature Encoding' },
  { key: 'model2', label: 'Highlight Detection' },
  { key: 'expand', label: 'Clip Expansion' },
  { key: 'cut', label: 'Video Cutting' },
  { key: 'vlm', label: 'Product & Highlight AI' },
];

const STAGE_LABEL_MAP = Object.fromEntries(STAGE_ORDER.map(item => [item.key, item.label]));

function lagSummary(progress: SessionProgressResponse): string {
  const isTerminal = progress.status === 'READY' || progress.status === 'PARTIAL' || progress.status === 'FAILED';
  if (isTerminal && (progress.live_edge_lag_sec === null || progress.live_edge_lag_sec <= 0)) {
    return 'Completed';
  }
  if (progress.live_edge_lag_sec === null) return 'Calculating lag';
  if (progress.live_edge_lag_sec <= 1) return 'At live edge';
  return `${Math.round(progress.live_edge_lag_sec)}s behind live`;
}

export function SessionStageProgressPanel({
  progress,
  onRetryClipVlm,
}: {
  progress: SessionProgressResponse | null;
  onRetryClipVlm?: (clipId: string) => Promise<unknown>;
}) {
  const [retryingId, setRetryingId] = useState<string | null>(null);
  const [retryError, setRetryError] = useState('');

  if (!progress) return null;

  const etaText =
    progress.eta_sec !== null && progress.eta_sec > 0
      ? `~${durationLabel(progress.eta_sec)} remaining`
      : progress.status === 'READY'
        ? 'Finished'
        : null;

  async function handleRetryVlm(clipId: string) {
    if (!onRetryClipVlm) return;
    setRetryingId(clipId);
    setRetryError('');
    try {
      await onRetryClipVlm(clipId);
    } catch (reason) {
      setRetryError(errorMessage(reason));
    } finally {
      setRetryingId(null);
    }
  }

  return (
    <Card
      data-testid="session-stage-progress"
      role="region"
      aria-label="Pipeline stage progress"
      className="space-y-4"
    >
      <div className="surface-heading">
        <div>
          <h2>Pipeline Stage Progress</h2>
          <p className="text-xs text-muted">Live extraction progress across all 7 processing stages.</p>
        </div>
        <div className="flex flex-wrap items-center gap-2 text-xs text-muted">
          <span className="inline-flex items-center gap-1 rounded-full border border-line bg-canvas px-2.5 py-1 font-medium text-ink">
            <Clock size={13} aria-hidden="true" />
            {lagSummary(progress)}
          </span>
          <span className="numeric inline-flex items-center gap-1 rounded-full border border-line bg-canvas px-2.5 py-1 font-medium text-ink">
            <Gauge size={13} aria-hidden="true" />
            {progress.throughput_live_min_per_wall_min.toFixed(1)}x live speed
          </span>
          {etaText && (
            <span className="numeric inline-flex items-center gap-1 rounded-full border border-line bg-canvas px-2.5 py-1 font-medium text-ink">
              {etaText}
            </span>
          )}
        </div>
      </div>

      <div className="grid gap-2.5 sm:grid-cols-2 lg:grid-cols-4 xl:grid-cols-7">
        {STAGE_ORDER.map(({ key, label }) => {
          const counts = progress.stages[key] ?? { completed: 0, total: 0, failed: 0 };
          const pct = counts.total > 0 ? Math.min(100, Math.round((counts.completed / counts.total) * 100)) : 0;
          return (
            <div key={key} className="flex min-w-0 flex-col justify-between gap-2 rounded-lg border border-line bg-canvas/50 p-3">
              <div className="flex items-start justify-between gap-2">
                <span className="text-xs font-semibold text-ink">{label}</span>
                {counts.failed > 0 && <Badge status="FAILED" label={`${counts.failed} failed`} />}
              </div>
              <div className="space-y-1.5">
                <Progress value={pct} aria-label={`${label} progress`} />
                <p className="numeric text-xs text-muted">
                  {counts.completed} / {counts.total}
                </p>
              </div>
            </div>
          );
        })}
      </div>

      {progress.latest_error && (
        <p role="alert" className="flex items-start gap-2 rounded-lg border border-red-200 bg-red-50 p-3 text-sm text-red-800">
          <AlertTriangle size={16} className="mt-0.5 shrink-0" aria-hidden="true" />
          <span className="min-w-0 [overflow-wrap:anywhere]">{progress.latest_error}</span>
        </p>
      )}

      {retryError && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {retryError}
        </p>
      )}

      {progress.retryable_items.length > 0 && (
        <div className="space-y-2 rounded-lg border border-amber-200 bg-amber-50/70 p-3">
          <p className="text-xs font-semibold text-amber-950 uppercase">Retryable Failures</p>
          <ul className="space-y-2">
            {progress.retryable_items.map(item => (
              <li
                key={`${item.target_type}-${item.target_id}`}
                className="flex flex-wrap items-center justify-between gap-2 rounded-md border border-amber-200 bg-surface px-3 py-2 text-xs"
              >
                <div className="min-w-0 space-y-0.5">
                  <p className="font-semibold text-ink">
                    {STAGE_LABEL_MAP[item.stage] ?? item.stage}
                  </p>
                  <p className="text-muted [overflow-wrap:anywhere]">{item.error || 'Processing step failed.'}</p>
                </div>
                {item.target_type === 'clip_vlm' && onRetryClipVlm && (
                  <Button
                    type="button"
                    variant="outline"
                    className="min-h-11 shrink-0"
                    disabled={retryingId === item.target_id}
                    onClick={() => void handleRetryVlm(item.target_id)}
                  >
                    <RefreshCw size={14} aria-hidden="true" />
                    {retryingId === item.target_id ? 'Retrying...' : 'Retry AI Details'}
                  </Button>
                )}
              </li>
            ))}
          </ul>
        </div>
      )}
    </Card>
  );
}
