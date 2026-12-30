import type { TraceSpanItem, TraceStatus } from '../../shared/api/types';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { Skeleton } from '../../shared/ui/skeleton';

function activeSegmentClass(status: TraceStatus): string {
  switch (status) {
    case 'FAILED':
      return 'bg-trace-failed';
    case 'RETRYING':
      return 'bg-trace-retrying';
    case 'SKIPPED':
      return 'bg-trace-skipped';
    default:
      return 'bg-trace-processing';
  }
}

export function TraceWaterfallTimeline({
  spans,
  total,
  hasMore = false,
  loadingMore = false,
  selectedTraceId,
  onSelectSpan,
  onLoadMore,
}: {
  spans: TraceSpanItem[];
  total: number;
  hasMore?: boolean;
  loadingMore?: boolean;
  selectedTraceId: number | null;
  onSelectSpan: (span: TraceSpanItem) => void;
  onLoadMore?: () => void;
}) {
  const maxDurationMs = Math.max(
    1,
    ...spans.map(span => span.total_ms || (span.wait_ms ?? 0) + (span.processing_ms ?? 0)),
  );

  return (
    <Card className="space-y-3">
      <div className="surface-heading">
        <h2>Stage Execution Waterfall</h2>
        <div className="flex flex-wrap items-center gap-3 text-xs text-muted">
          <span className="inline-flex items-center gap-1.5">
            <span className="size-2.5 rounded-sm bg-trace-wait" /> Wait (ms)
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="size-2.5 rounded-sm bg-trace-processing" /> Processing (ms)
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="size-2.5 rounded-sm bg-trace-retrying" /> Retrying
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="size-2.5 rounded-sm bg-trace-failed" /> Failed
          </span>
          <span className="inline-flex items-center gap-1.5">
            <span className="size-2.5 rounded-sm bg-trace-skipped" /> Skipped
          </span>
          <span className="numeric font-semibold text-ink">
            Showing {spans.length} of {total} spans
          </span>
        </div>
      </div>

      {spans.length === 0 ? (
        <p className="text-sm text-muted">No trace spans match the active filters for this session.</p>
      ) : (
        <div className="md:overflow-x-auto">
          <div className="divide-y divide-line md:min-w-[680px]">
            {spans.map(span => {
              const waitMs = Math.max(0, span.wait_ms ?? 0);
              const procMs = Math.max(0, span.processing_ms ?? 0);
              const totalMs = Math.max(span.total_ms, waitMs + procMs);
              const scalePct = totalMs > 0 ? Math.max(4, Math.min(100, (totalMs / maxDurationMs) * 100)) : 2;
              const waitShare = totalMs > 0 ? (waitMs / totalMs) * scalePct : 0;
              const procShare = Math.max(scalePct - waitShare, totalMs > 0 ? 1 : 2);
              const isSelected = selectedTraceId === span.trace_id;

              return (
                <button
                  key={span.trace_id}
                  type="button"
                  data-testid="trace-span-row"
                  aria-pressed={isSelected}
                  onClick={() => onSelectSpan(span)}
                  className={cn(
                    'grid min-h-11 w-full grid-cols-1 gap-2 px-2 py-2.5 text-left transition-colors md:grid-cols-[15rem_minmax(12rem,1fr)_12rem] md:items-center md:gap-3',
                    isSelected ? 'bg-purple-50/60 ring-1 ring-inset ring-operator/30' : 'hover:bg-canvas',
                  )}
                >
                  <div className="min-w-0 space-y-1">
                    <div className="flex flex-wrap items-center gap-1.5">
                      <span className="font-mono text-xs font-semibold text-ink">{span.stage}</span>
                      <Badge status={span.status} />
                      {span.retry_count > 0 && (
                        <span className="numeric rounded bg-amber-100 px-1.5 py-0.5 text-[10px] font-semibold text-amber-900">
                          Retry x{span.retry_count}
                        </span>
                      )}
                    </div>
                    <p className="truncate font-mono text-[11px] text-muted" title={span.entity_id}>
                      {span.entity_type}: {span.entity_id}
                    </p>
                  </div>

                  <div className="flex h-6 min-w-0 items-center rounded bg-slate-100 px-1">
                    <div className="flex h-3.5 w-full items-center overflow-hidden rounded-sm">
                      {waitShare > 0 && (
                        <span
                          className="h-full bg-trace-wait"
                          style={{ width: `${waitShare}%` }}
                          title={`Queue wait: ${waitMs} ms`}
                        />
                      )}
                      <span
                        className={cn('h-full', activeSegmentClass(span.status))}
                        style={{ width: `${procShare}%` }}
                        title={`Processing: ${procMs} ms`}
                      />
                    </div>
                  </div>

                  <div
                    data-testid="trace-span-duration"
                    className="numeric flex min-w-0 flex-wrap items-baseline justify-between gap-x-2 text-[11px] text-muted md:block md:text-right"
                  >
                    <p className="font-semibold text-ink">{totalMs.toLocaleString()} ms total</p>
                    <p>
                      wait {waitMs} ms / run {procMs} ms
                    </p>
                  </div>
                </button>
              );
            })}

            {loadingMore && (
              <div role="status" aria-label="Loading more trace spans..." className="space-y-2 py-2.5">
                <Skeleton className="h-10 w-full" />
                <Skeleton className="h-10 w-full" />
              </div>
            )}
          </div>
        </div>
      )}

      {hasMore && onLoadMore && (
        <div className="flex items-center justify-between gap-3 border-t border-line pt-3">
          <span className="numeric text-xs text-muted">
            Showing {spans.length} of {total} spans
          </span>
          <Button
            type="button"
            variant="outline"
            data-testid="load-more-trace-spans"
            disabled={loadingMore}
            onClick={onLoadMore}
            className="min-h-11"
          >
            {loadingMore ? 'Loading more...' : 'Load more'}
          </Button>
        </div>
      )}
    </Card>
  );
}
