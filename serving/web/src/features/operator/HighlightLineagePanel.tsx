import { ChevronDown, ChevronRight } from 'lucide-react';
import { useState } from 'react';
import type {
  HighlightLineageResponse,
  HighlightLineageStep,
  HighlightLineageSummary,
  SessionTraceHighlightSummary,
  TraceSpanItem,
} from '../../shared/api/types';
import { durationLabel, timeRange } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { Skeleton, WaterfallSkeleton } from '../../shared/ui/skeleton';
import { formatMs } from './operatorUtils';

export interface SelectedLineageTarget {
  step: HighlightLineageStep;
  summary: HighlightLineageSummary;
  span: TraceSpanItem | null;
}

function stepBarClass(status: HighlightLineageStep['status']): string {
  switch (status) {
    case 'FAILED':
      return 'bg-trace-failed';
    case 'RETRYING':
      return 'bg-trace-retrying';
    case 'SKIPPED':
    case 'MISSING':
      return 'bg-trace-skipped';
    default:
      return 'bg-trace-processing';
  }
}

export function HighlightLineagePanel({
  highlights,
  selectedClipId,
  lineage,
  loading,
  loadingMoreSegments,
  error,
  selectedKey,
  onSelectClip,
  onLoadMoreSegments,
  onSelectTarget,
}: {
  highlights: SessionTraceHighlightSummary[];
  selectedClipId: string | null;
  lineage: HighlightLineageResponse | null;
  loading: boolean;
  loadingMoreSegments: boolean;
  error: string;
  selectedKey: string | null;
  onSelectClip: (clipId: string) => void;
  onLoadMoreSegments: () => void;
  onSelectTarget: (target: SelectedLineageTarget) => void;
}) {
  const [expandedSteps, setExpandedSteps] = useState<Record<number, boolean>>({});

  function toggleExpand(stepNumber: number) {
    setExpandedSteps(current => ({ ...current, [stepNumber]: !current[stepNumber] }));
  }

  if (highlights.length === 0) {
    return (
      <Card data-testid="highlight-lineage-panel" className="text-sm text-muted">
        No highlights have been detected in this session yet.
      </Card>
    );
  }

  const maxStepMs = Math.max(
    1,
    ...(lineage?.steps ?? []).map(step => step.total_wait_ms + step.total_processing_ms),
  );
  const selectedHighlight = highlights.find(hl => hl.clip_id === selectedClipId) ?? null;

  return (
    <div
      data-testid="highlight-lineage-panel"
      className="grid min-w-0 gap-4 lg:grid-cols-[minmax(0,20rem)_minmax(0,1fr)]"
    >
      <Card className="space-y-3" role="region" aria-label="Session highlights">
        <div className="surface-heading">
          <h2>Highlights ({highlights.length})</h2>
          <span className="text-xs text-muted">Select to trace</span>
        </div>

        <div className="divide-y divide-line">
          {highlights.map(hl => {
            const isSelected = hl.clip_id !== null && hl.clip_id === selectedClipId;
            const title = hl.product_name || `Highlight #${hl.rank}`;
            return (
              <button
                key={hl.highlight_id}
                type="button"
                data-testid="lineage-highlight-item"
                aria-pressed={isSelected}
                disabled={!hl.clip_id}
                onClick={() => hl.clip_id && onSelectClip(hl.clip_id)}
                className={cn(
                  'flex min-h-11 w-full flex-col gap-1 px-2.5 py-2.5 text-left transition-colors disabled:cursor-not-allowed disabled:opacity-60',
                  isSelected ? 'bg-purple-50/70 ring-1 ring-inset ring-operator/30' : 'hover:bg-canvas',
                )}
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="truncate text-xs font-semibold text-ink">
                    #{hl.rank} {title}
                  </span>
                  {hl.failed_stage_count > 0 ? (
                    <Badge status="FAILED" label={`${hl.failed_stage_count} failed`} />
                  ) : hl.cut_status ? (
                    <Badge status={hl.cut_status} />
                  ) : null}
                </div>
                <div className="numeric flex flex-wrap items-center justify-between gap-2 text-[11px] text-muted">
                  <span>
                    {timeRange(hl.start_sec, hl.end_sec)} · {hl.covered_segment_count} segs
                  </span>
                  <span>{formatMs(hl.total_processing_ms)}</span>
                </div>
                {!hl.clip_id && <span className="text-[11px] text-muted">Clip file not generated yet</span>}
              </button>
            );
          })}
        </div>
      </Card>

      <div className="min-w-0 space-y-4">
        {error && (
          <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
            {error}
          </p>
        )}

        {!selectedClipId ? (
          <Card className="text-sm text-muted">
            {selectedHighlight
              ? 'This highlight does not have a cut clip ID yet.'
              : 'Select a highlight with a clip to inspect its 7-step causal lineage.'}
          </Card>
        ) : loading && !lineage ? (
          <WaterfallSkeleton rows={7} label="Loading highlight causal lineage..." />
        ) : lineage && !lineage.has_trace_data ? (
          <Card data-testid="trace-no-data-card" className="space-y-1.5 text-sm text-muted">
            <p className="font-semibold text-ink">Trace spans unavailable for this highlight</p>
            <p>
              This session was processed before fine-grained trace instrumentation was enabled, so per-stage trace spans
              are unavailable.
            </p>
          </Card>
        ) : lineage ? (
          <Card className="space-y-3">
            <div className="surface-heading border-b border-line pb-3">
              <div className="min-w-0 space-y-0.5">
                <p className="text-xs font-semibold text-operator uppercase">7-Step Causal Lineage</p>
                <h2 className="truncate">
                  #{lineage.highlight_summary.rank}{' '}
                  {lineage.highlight_summary.product_name || 'Highlight Clip'}
                </h2>
                <p className="numeric text-xs text-muted">
                  Window {timeRange(lineage.highlight_summary.start_sec, lineage.highlight_summary.end_sec)} (
                  {durationLabel(lineage.highlight_summary.duration_sec)}) ·{' '}
                  {lineage.highlight_summary.covered_segment_count} segments ·{' '}
                  {lineage.highlight_summary.expansion_mode}
                  {lineage.highlight_summary.seed_frame !== null
                    ? ` · seed #${lineage.highlight_summary.seed_frame}`
                    : ''}
                </p>
              </div>
              <div className="flex flex-wrap items-center gap-2">
                <Badge status={lineage.highlight_summary.cut_status} label={`Cut ${lineage.highlight_summary.cut_status.toLowerCase()}`} />
                <Badge status={lineage.highlight_summary.vlm_status} label={`VLM ${lineage.highlight_summary.vlm_status.toLowerCase()}`} />
              </div>
            </div>

            <div className="divide-y divide-line">
              {lineage.steps.map(step => {
                const totalMs = Math.max(0, step.total_wait_ms + step.total_processing_ms);
                const scalePct = totalMs > 0 ? Math.max(4, Math.min(100, (totalMs / maxStepMs) * 100)) : 2;
                const waitShare = totalMs > 0 ? (step.total_wait_ms / totalMs) * scalePct : 0;
                const procShare = Math.max(scalePct - waitShare, totalMs > 0 ? 1 : 2);
                const stepKey = `step-${step.step_number}`;
                const isSelected = selectedKey === stepKey;
                const isExpanded = Boolean(expandedSteps[step.step_number]);

                return (
                  <div key={step.step_number} className="py-1.5">
                    <div
                      className={cn(
                        'grid grid-cols-1 gap-2 rounded-lg px-2 py-2 transition-colors md:grid-cols-[15rem_minmax(10rem,1fr)_11rem] md:items-center md:gap-3',
                        isSelected ? 'bg-purple-50/70 ring-1 ring-inset ring-operator/30' : 'hover:bg-canvas',
                      )}
                    >
                      <div className="flex min-w-0 items-start gap-1.5">
                        {step.is_grouped && step.spans.length > 0 && (
                          <button
                            type="button"
                            data-testid={`lineage-step-expand-${step.step_number}`}
                            aria-expanded={isExpanded}
                            aria-label={`${isExpanded ? 'Collapse' : 'Expand'} ${step.label} segments`}
                            onClick={() => toggleExpand(step.step_number)}
                            className="inline-flex min-h-11 min-w-11 shrink-0 items-center justify-center rounded-md text-muted hover:bg-slate-100 hover:text-ink"
                          >
                            {isExpanded ? (
                              <ChevronDown size={15} aria-hidden="true" />
                            ) : (
                              <ChevronRight size={15} aria-hidden="true" />
                            )}
                          </button>
                        )}
                        <button
                          type="button"
                          data-testid="lineage-step-row"
                          aria-pressed={isSelected}
                          onClick={() =>
                            onSelectTarget({
                              step,
                              summary: lineage.highlight_summary,
                              span: step.spans[0] ?? null,
                            })
                          }
                          className="min-h-11 min-w-0 flex-1 text-left"
                        >
                          <div className="flex flex-wrap items-center gap-1.5">
                            <span className="text-xs font-semibold text-ink">
                              {step.step_number}. {step.label}
                            </span>
                            <Badge status={step.status} />
                            {step.retrying_count > 0 && (
                              <span className="numeric rounded bg-amber-100 px-1.5 py-0.5 text-[10px] font-semibold text-amber-900">
                                Retry x{step.retrying_count}
                              </span>
                            )}
                          </div>
                          {step.is_grouped ? (
                            <p className="numeric text-[11px] text-muted">
                              {step.total_spans} segments · avg {Math.round(step.avg_processing_ms)} ms / total{' '}
                              {Math.round(step.total_processing_ms)} ms
                            </p>
                          ) : (
                            <p className="truncate text-[11px] text-muted">{step.business_context}</p>
                          )}
                        </button>
                      </div>

                      <button
                        type="button"
                        onClick={() =>
                          onSelectTarget({
                            step,
                            summary: lineage.highlight_summary,
                            span: step.spans[0] ?? null,
                          })
                        }
                        aria-label={`Inspect ${step.label} timing`}
                        className="flex h-7 min-w-0 items-center rounded bg-slate-100 px-1"
                      >
                        <div className="flex h-3.5 w-full items-center overflow-hidden rounded-sm">
                          {waitShare > 0 && (
                            <span
                              className="h-full bg-trace-wait"
                              style={{ width: `${waitShare}%` }}
                              title={`Wait: ${step.total_wait_ms} ms`}
                            />
                          )}
                          <span
                            className={cn('h-full', stepBarClass(step.status))}
                            style={{ width: `${procShare}%` }}
                            title={`Processing: ${step.total_processing_ms} ms`}
                          />
                        </div>
                      </button>

                      <div className="numeric flex min-w-0 flex-wrap items-baseline justify-between gap-x-2 text-[11px] text-muted md:block md:text-right">
                        <p className="font-semibold text-ink">{totalMs.toLocaleString()} ms total</p>
                        <p>
                          wait {step.total_wait_ms} ms / run {step.total_processing_ms} ms
                        </p>
                      </div>
                    </div>

                    {step.is_grouped && isExpanded && (
                      <div className="mt-1 ml-4 space-y-1 border-l-2 border-line pl-3">
                        {step.spans.map(span => {
                          const spanKey = `span-${span.trace_id}`;
                          const spanSelected = selectedKey === spanKey;
                          return (
                            <button
                              key={span.trace_id}
                              type="button"
                              data-testid="lineage-segment-span"
                              aria-pressed={spanSelected}
                              onClick={() =>
                                onSelectTarget({
                                  step,
                                  summary: lineage.highlight_summary,
                                  span,
                                })
                              }
                              className={cn(
                                'flex min-h-11 w-full flex-wrap items-center justify-between gap-2 rounded-md px-2.5 py-1.5 text-left text-xs transition-colors',
                                spanSelected
                                  ? 'bg-purple-50/70 ring-1 ring-operator/30'
                                  : 'bg-canvas/50 hover:bg-slate-100',
                              )}
                            >
                              <div className="flex flex-wrap items-center gap-2">
                                <span className="font-mono font-semibold text-ink">
                                  segment {span.entity_id}
                                </span>
                                <Badge status={span.status} />
                                {span.worker_id && <span className="font-mono text-[11px] text-muted">{span.worker_id}</span>}
                              </div>
                              <span className="numeric text-[11px] text-muted">
                                wait {span.wait_ms ?? 0} ms / run {span.processing_ms ?? 0} ms ({span.total_ms} ms)
                              </span>
                            </button>
                          );
                        })}

                        {loadingMoreSegments && (
                          <div role="status" aria-label="Loading more segments..." className="space-y-1.5 py-1">
                            <Skeleton className="h-9 w-full" />
                            <Skeleton className="h-9 w-full" />
                          </div>
                        )}

                        {step.has_more_spans && (
                          <Button
                            type="button"
                            variant="outline"
                            data-testid="load-more-segments"
                            disabled={loadingMoreSegments}
                            onClick={onLoadMoreSegments}
                            className="min-h-11 text-xs"
                          >
                            {loadingMoreSegments ? 'Loading segments...' : 'Load more segments'}
                          </Button>
                        )}
                      </div>
                    )}
                  </div>
                );
              })}
            </div>
          </Card>
        ) : null}
      </div>
    </div>
  );
}
