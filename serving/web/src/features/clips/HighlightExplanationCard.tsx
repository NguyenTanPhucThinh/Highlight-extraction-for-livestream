import { AlertCircle, Lightbulb, Megaphone, PlayCircle } from 'lucide-react';
import type { ClipSummary } from '../../shared/api/types';
import { clockTime, formatHighlightType } from '../../shared/lib/format';
import { Card } from '../../shared/ui/card';

function formatSourceType(sourceType: string): string {
  const normalized = sourceType.trim().toLowerCase();
  if (normalized === 'transcript' || normalized === 'speech' || normalized === 'stt') return 'Speech';
  if (normalized === 'chat' || normalized === 'comments') return 'Chat';
  if (normalized === 'visual' || normalized === 'frame' || normalized === 'video') return 'Visual';
  if (normalized === 'activity' || normalized === 'interaction' || normalized === 'engagement') return 'Activity';
  return normalized.charAt(0).toUpperCase() + normalized.slice(1);
}

export function HighlightExplanationCard({
  clip,
  onSeek,
}: {
  clip?: ClipSummary | null;
  onSeek?: (timestampSec: number) => void;
}) {
  const explanation = clip?.explanation ?? null;

  return (
    <Card data-testid="highlight-explanation-card" role="region" aria-label="Why this highlight" className="space-y-3">
      <div className="surface-heading">
        <div className="flex items-center gap-2">
          <Lightbulb size={16} aria-hidden="true" className="text-accent" />
          <h2>Why This Highlight</h2>
        </div>
        {explanation && (
          <span className="inline-flex items-center rounded-full bg-blue-50 px-2.5 py-1 text-xs font-semibold text-blue-800">
            {formatHighlightType(explanation.highlight_type)}
          </span>
        )}
      </div>

      {!clip || clip.cut_status === 'FAILED' ? (
        <p className="text-sm text-muted">
          {clip?.cut_status === 'FAILED'
            ? 'Highlight explanation is unavailable because clip cutting failed.'
            : 'Select a ready clip to inspect why this moment stood out.'}
        </p>
      ) : !explanation ? (
        <p role="status" className="rounded-lg bg-canvas p-3 text-sm text-muted">
          {clip.vlm_status === 'PENDING'
            ? 'Highlight explanation is being generated...'
            : 'Detailed highlight explanation is not available for this clip yet.'}
        </p>
      ) : (
        <div className="space-y-3">
          <div className="space-y-1.5">
            <p className="text-sm font-semibold text-ink [overflow-wrap:anywhere]">{explanation.summary}</p>
            <p className="text-sm text-muted [overflow-wrap:anywhere]">{explanation.special_reason}</p>
          </div>

          {explanation.call_to_action && (
            <div className="flex items-start gap-2 rounded-lg border border-blue-200 bg-blue-50/70 px-3 py-2 text-xs text-blue-950">
              <Megaphone size={14} className="mt-0.5 shrink-0 text-accent" aria-hidden="true" />
              <div className="min-w-0">
                <span className="font-semibold">Call to action: </span>
                <span className="[overflow-wrap:anywhere]">{explanation.call_to_action}</span>
              </div>
            </div>
          )}

          {explanation.evidence.length > 0 && (
            <div className="space-y-1.5">
              <p className="text-xs font-semibold text-muted uppercase">Timestamped Evidence</p>
              <div className="flex flex-wrap gap-2">
                {explanation.evidence.map((item, idx) => (
                  <button
                    key={`${item.source_type}-${item.timestamp_sec}-${idx}`}
                    type="button"
                    data-testid="evidence-chip"
                    onClick={() => onSeek?.(item.timestamp_sec)}
                    className="inline-flex min-h-11 max-w-full items-center gap-2 rounded-lg border border-line bg-canvas px-3 py-1.5 text-left text-xs transition-colors hover:border-accent hover:bg-blue-50/60"
                  >
                    <PlayCircle size={14} className="shrink-0 text-accent" aria-hidden="true" />
                    <span className="shrink-0 font-semibold text-ink">{formatSourceType(item.source_type)}</span>
                    <span className="numeric shrink-0 rounded bg-slate-200/70 px-1.5 py-0.5 font-medium text-ink">
                      {clockTime(item.timestamp_sec)}
                    </span>
                    <span className="min-w-0 truncate text-muted">"{item.quote}"</span>
                  </button>
                ))}
              </div>
            </div>
          )}

          {(explanation.boundary_reason_start || explanation.boundary_reason_end) && (
            <dl className="grid gap-2 rounded-lg border border-line bg-canvas/50 p-3 text-xs sm:grid-cols-2">
              {explanation.boundary_reason_start && (
                <div className="space-y-0.5">
                  <dt className="font-semibold text-muted">Clip starts when</dt>
                  <dd className="text-ink [overflow-wrap:anywhere]">{explanation.boundary_reason_start}</dd>
                </div>
              )}
              {explanation.boundary_reason_end && (
                <div className="space-y-0.5">
                  <dt className="font-semibold text-muted">Clip ends when</dt>
                  <dd className="text-ink [overflow-wrap:anywhere]">{explanation.boundary_reason_end}</dd>
                </div>
              )}
            </dl>
          )}

          {explanation.uncertainties.length > 0 && (
            <div className="rounded-lg border border-amber-200 bg-amber-50 p-3 text-xs text-amber-950">
              <div className="mb-1 flex items-center gap-1.5 font-semibold">
                <AlertCircle size={14} aria-hidden="true" />
                <span>Uncertainties</span>
              </div>
              <ul className="list-disc space-y-0.5 pl-4">
                {explanation.uncertainties.map((item, idx) => (
                  <li key={idx} className="[overflow-wrap:anywhere]">
                    {item}
                  </li>
                ))}
              </ul>
            </div>
          )}
        </div>
      )}
    </Card>
  );
}
