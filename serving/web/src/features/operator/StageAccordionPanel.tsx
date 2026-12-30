import { ChevronDown, ChevronRight } from 'lucide-react';
import { useEffect, useRef, useState } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type { SessionTraceStageSummary, TraceSpanItem } from '../../shared/api/types';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { Skeleton, WaterfallSkeleton } from '../../shared/ui/skeleton';

const STAGE_BATCH_SIZE = 30;

interface StageBucket {
  spans: TraceSpanItem[];
  total: number;
  hasMore: boolean;
  loading: boolean;
  loadingMore: boolean;
  error: string;
  loaded: boolean;
}

const EMPTY_BUCKET: StageBucket = {
  spans: [],
  total: 0,
  hasMore: false,
  loading: false,
  loadingMore: false,
  error: '',
  loaded: false,
};

export function StageAccordionPanel({
  sessionId,
  stages,
  expandedStage,
  refreshNonce,
  selectedTraceId,
  onToggleStage,
  onSelectSpan,
}: {
  sessionId: string;
  stages: SessionTraceStageSummary[];
  expandedStage: string | null;
  refreshNonce: number;
  selectedTraceId: number | null;
  onToggleStage: (stage: string) => void;
  onSelectSpan: (span: TraceSpanItem) => void;
}) {
  const [buckets, setBuckets] = useState<Record<string, StageBucket>>({});
  const requestedRef = useRef<Set<string>>(new Set());

  useEffect(() => {
    requestedRef.current = new Set();
    setBuckets({});
  }, [sessionId, refreshNonce]);

  useEffect(() => {
    if (!expandedStage || !sessionId) return;
    if (requestedRef.current.has(expandedStage)) return;
    requestedRef.current.add(expandedStage);

    const targetStage = expandedStage;
    let settled = false;
    const controller = new AbortController();
    setBuckets(curr => ({
      ...curr,
      [targetStage]: { ...(curr[targetStage] ?? EMPTY_BUCKET), loading: true, error: '' },
    }));

    void api
      .getOperatorSessionTrace(
        sessionId,
        { stage: targetStage, limit: STAGE_BATCH_SIZE, offset: 0 },
        controller.signal,
      )
      .then(res => {
        if (controller.signal.aborted) return;
        settled = true;
        setBuckets(curr => ({
          ...curr,
          [targetStage]: {
            spans: res.spans,
            total: res.total,
            hasMore: res.has_more,
            loading: false,
            loadingMore: false,
            error: '',
            loaded: true,
          },
        }));
      })
      .catch(err => {
        if (controller.signal.aborted || err?.name === 'AbortError') return;
        settled = true;
        setBuckets(curr => ({
          ...curr,
          [targetStage]: {
            ...(curr[targetStage] ?? EMPTY_BUCKET),
            loading: false,
            error: errorMessage(err),
          },
        }));
      });

    return () => {
      if (!settled) {
        requestedRef.current.delete(targetStage);
      }
      controller.abort();
    };
  }, [expandedStage, sessionId, refreshNonce]);

  async function handleLoadMore(stage: string) {
    const bucket = buckets[stage];
    if (!bucket || bucket.loadingMore || !bucket.hasMore) return;
    setBuckets(curr => ({
      ...curr,
      [stage]: { ...bucket, loadingMore: true, error: '' },
    }));
    try {
      const res = await api.getOperatorSessionTrace(sessionId, {
        stage,
        limit: STAGE_BATCH_SIZE,
        offset: bucket.spans.length,
      });
      setBuckets(curr => {
        const current = curr[stage] ?? bucket;
        const seen = new Set(current.spans.map(s => s.trace_id));
        const merged = [...current.spans, ...res.spans.filter(s => !seen.has(s.trace_id))];
        return {
          ...curr,
          [stage]: {
            spans: merged,
            total: res.total,
            hasMore: res.has_more,
            loading: false,
            loadingMore: false,
            error: '',
            loaded: true,
          },
        };
      });
    } catch (err) {
      setBuckets(curr => ({
        ...curr,
        [stage]: { ...(curr[stage] ?? bucket), loadingMore: false, error: errorMessage(err) },
      }));
    }
  }

  return (
    <div data-testid="stage-accordion-panel" className="space-y-3">
      {stages.map(stage => {
        const isExpanded = expandedStage === stage.stage;
        const bucket = buckets[stage.stage] ?? EMPTY_BUCKET;

        return (
          <Card key={stage.stage} className="overflow-hidden p-0 sm:p-0">
            <button
              type="button"
              data-testid={`stage-accordion-btn-${stage.stage}`}
              aria-expanded={isExpanded}
              onClick={() => onToggleStage(stage.stage)}
              className="flex min-h-11 w-full flex-wrap items-center justify-between gap-3 px-4 py-3 text-left transition-colors hover:bg-canvas"
            >
              <div className="flex min-w-0 items-center gap-2.5">
                {isExpanded ? (
                  <ChevronDown size={16} className="shrink-0 text-muted" aria-hidden="true" />
                ) : (
                  <ChevronRight size={16} className="shrink-0 text-muted" aria-hidden="true" />
                )}
                <div className="min-w-0">
                  <span className="text-sm font-semibold text-ink">{stage.label}</span>
                  <span className="ml-2 font-mono text-xs text-muted">{stage.stage}</span>
                  <span className="ml-2 text-xs text-muted">({stage.service_name})</span>
                </div>
              </div>

              <div className="numeric flex flex-wrap items-center gap-2 text-xs">
                <span className="font-semibold text-ink">
                  {stage.succeeded_count}/{stage.total_count} ok
                </span>
                {stage.failed_count > 0 && <Badge status="FAILED" label={`${stage.failed_count} failed`} />}
                {stage.retrying_count > 0 && <Badge status="RETRYING" label={`${stage.retrying_count} retry`} />}
                <span className="text-muted">
                  p50 {Math.round(stage.p50_ms)} ms / p95 {Math.round(stage.p95_ms)} ms
                </span>
              </div>
            </button>

            {isExpanded && (
              <div className="border-t border-line bg-canvas/30 p-4 space-y-3">
                {bucket.error && (
                  <p role="alert" className="rounded-lg bg-red-50 p-3 text-xs text-red-800">
                    {bucket.error}
                  </p>
                )}

                {bucket.loading ? (
                  <WaterfallSkeleton rows={4} label={`Loading ${stage.label} spans...`} />
                ) : bucket.spans.length === 0 ? (
                  <p className="text-xs text-muted">No spans recorded for {stage.label}.</p>
                ) : (
                  <>
                    <p className="numeric text-xs font-medium text-muted">
                      Showing {bucket.spans.length} of {bucket.total} spans
                    </p>
                    <div className="divide-y divide-line rounded-lg border border-line bg-surface">
                      {bucket.spans.map(span => {
                        const isSelected = selectedTraceId === span.trace_id;
                        return (
                          <button
                            key={span.trace_id}
                            type="button"
                            data-testid="stage-accordion-span-row"
                            aria-pressed={isSelected}
                            onClick={() => onSelectSpan(span)}
                            className={cn(
                              'flex min-h-11 w-full flex-wrap items-center justify-between gap-2 px-3 py-2 text-left text-xs transition-colors',
                              isSelected ? 'bg-purple-50/70 ring-1 ring-inset ring-operator/30' : 'hover:bg-canvas',
                            )}
                          >
                            <div className="flex min-w-0 flex-wrap items-center gap-2">
                              <span className="font-mono font-semibold text-ink">
                                {span.entity_type}: {span.entity_id}
                              </span>
                              <Badge status={span.status} />
                              {span.retry_count > 0 && (
                                <span className="numeric rounded bg-amber-100 px-1.5 py-0.5 text-[10px] font-semibold text-amber-900">
                                  Retry x{span.retry_count}
                                </span>
                              )}
                              {span.worker_id && (
                                <span className="font-mono text-[11px] text-muted">{span.worker_id}</span>
                              )}
                            </div>
                            <span className="numeric text-muted">
                              wait {span.wait_ms ?? 0} ms / run {span.processing_ms ?? 0} ms ({span.total_ms} ms)
                            </span>
                          </button>
                        );
                      })}
                    </div>

                    {bucket.loadingMore && (
                      <div role="status" aria-label={`Loading more ${stage.label} spans...`} className="space-y-2">
                        <Skeleton className="h-10 w-full" />
                        <Skeleton className="h-10 w-full" />
                      </div>
                    )}

                    {bucket.hasMore && (
                      <Button
                        type="button"
                        variant="outline"
                        data-testid={`load-more-stage-${stage.stage}`}
                        disabled={bucket.loadingMore}
                        onClick={() => void handleLoadMore(stage.stage)}
                        className="min-h-11"
                      >
                        {bucket.loadingMore ? 'Loading more...' : 'Load more'}
                      </Button>
                    )}
                  </>
                )}
              </div>
            )}
          </Card>
        );
      })}
    </div>
  );
}
