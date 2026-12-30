import { AlertCircle } from 'lucide-react';
import type { SessionTraceStageSummary } from '../../shared/api/types';
import { cn } from '../../shared/lib/utils';
import { Card } from '../../shared/ui/card';

export function SessionFunnelBar({
  stages,
  totalSpans,
  activeStage,
  onSelectStage,
}: {
  stages: SessionTraceStageSummary[];
  totalSpans: number;
  activeStage?: string | null;
  onSelectStage: (stage: string) => void;
}) {
  return (
    <Card data-testid="session-funnel-bar" className="space-y-3" role="region" aria-label="7-stage execution funnel">
      <div className="surface-heading">
        <div>
          <h2>7-Stage Execution Funnel</h2>
          <p className="text-xs text-muted">Click any stage to drill into its individual execution spans.</p>
        </div>
        <span className="numeric text-xs font-semibold text-ink">{totalSpans.toLocaleString()} total spans</span>
      </div>

      <div className="grid gap-2 sm:grid-cols-2 md:grid-cols-4 lg:grid-cols-7">
        {stages.map(stage => {
          const isSelected = activeStage === stage.stage;
          const hasFailure = stage.failed_count > 0;
          const hasRetry = stage.retrying_count > 0;

          return (
            <button
              key={stage.stage}
              type="button"
              data-testid={`funnel-stage-${stage.stage}`}
              aria-pressed={isSelected}
              onClick={() => onSelectStage(stage.stage)}
              className={cn(
                'flex min-h-11 min-w-0 flex-col justify-between gap-1.5 rounded-lg border p-2.5 text-left transition-colors',
                isSelected
                  ? 'border-operator bg-purple-50/70 ring-1 ring-operator/40'
                  : hasFailure
                    ? 'border-red-200 bg-red-50/40 hover:border-red-300 hover:bg-red-50/70'
                    : 'border-line bg-canvas/50 hover:border-slate-300 hover:bg-slate-50',
              )}
            >
              <div className="flex min-w-0 items-center justify-between gap-1.5">
                <span className="truncate text-xs font-semibold text-ink">{stage.label}</span>
                {hasFailure ? (
                  <span className="numeric inline-flex shrink-0 items-center gap-1 rounded-full bg-red-100 px-1.5 py-0.5 text-[10px] font-semibold text-red-800">
                    <AlertCircle size={10} aria-hidden="true" />
                    {stage.failed_count} failed
                  </span>
                ) : hasRetry ? (
                  <span className="numeric shrink-0 rounded-full bg-amber-100 px-1.5 py-0.5 text-[10px] font-semibold text-amber-900">
                    {stage.retrying_count} retry
                  </span>
                ) : null}
              </div>

              <div className="numeric text-base font-semibold text-ink">
                {stage.succeeded_count}/{stage.total_count}
                <span className="ml-1 text-[11px] font-normal text-muted">ok</span>
              </div>

              <div className="numeric flex flex-wrap gap-x-2 text-[11px] leading-tight text-muted">
                <span>p50 {Math.round(stage.p50_ms)} ms</span>
                <span>p95 {Math.round(stage.p95_ms)} ms</span>
              </div>
            </button>
          );
        })}
      </div>
    </Card>
  );
}
