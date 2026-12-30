import { ExternalLink, RotateCcw } from 'lucide-react';
import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type { TraceSpanItem } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { formatMs, formatSafeValue, resolveSpanRetryTarget } from './operatorUtils';

export function TraceSpanInspector({
  span,
  onRetried,
}: {
  span: TraceSpanItem | null;
  onRetried?: () => void;
}) {
  const [retrying, setRetrying] = useState(false);
  const [feedback, setFeedback] = useState('');
  const [retryError, setRetryError] = useState('');

  useEffect(() => {
    setFeedback('');
    setRetryError('');
  }, [span?.trace_id]);

  if (!span) {
    return (
      <Card data-testid="trace-span-inspector" className="text-sm text-muted">
        Click any waterfall span above to inspect timestamps, worker ID, sanitized metadata, and retry options.
      </Card>
    );
  }

  const retryTarget = resolveSpanRetryTarget(span);
  const metaEntries = Object.entries(span.metadata_json ?? {});

  async function handleRetry() {
    if (!retryTarget) return;
    setRetrying(true);
    setFeedback('');
    setRetryError('');
    try {
      const res = await api.retryOperatorTarget(retryTarget);
      setFeedback(`Queued ${res.target_type} retry (${res.target_id}) at ${dateLabel(res.retry_queued_at)}`);
      onRetried?.();
    } catch (err) {
      setRetryError(errorMessage(err));
    } finally {
      setRetrying(false);
    }
  }

  return (
    <Card data-testid="trace-span-inspector" className="space-y-4" role="region" aria-label="Span inspector">
      <div className="surface-heading">
        <div className="space-y-0.5">
          <p className="text-xs font-semibold text-operator uppercase">Span Inspector</p>
          <h2 className="font-mono text-base">
            {span.stage} ({span.entity_type}: {span.entity_id})
          </h2>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Badge status={span.status} />
          {span.metadata_json?.synthesized === true && (
            <span className="rounded-full bg-slate-100 px-2.5 py-0.5 text-xs font-semibold text-muted">
              synthesized
            </span>
          )}
        </div>
      </div>

      <dl className="grid gap-3 text-xs sm:grid-cols-3 lg:grid-cols-4">
        <div>
          <dt className="text-muted">Service / Worker</dt>
          <dd className="font-mono font-semibold text-ink">
            {span.service_name} / {span.worker_id || 'unassigned'}
          </dd>
        </div>
        <div>
          <dt className="text-muted">Queue Wait</dt>
          <dd className="numeric font-semibold text-ink">{formatMs(span.wait_ms)}</dd>
        </div>
        <div>
          <dt className="text-muted">Processing</dt>
          <dd className="numeric font-semibold text-ink">{formatMs(span.processing_ms)}</dd>
        </div>
        <div>
          <dt className="text-muted">Total Duration</dt>
          <dd className="numeric font-semibold text-ink">{formatMs(span.total_ms)}</dd>
        </div>
        <div>
          <dt className="text-muted">Queued At</dt>
          <dd className="numeric text-ink">{span.queued_at ? dateLabel(span.queued_at) : 'not recorded'}</dd>
        </div>
        <div>
          <dt className="text-muted">Started At</dt>
          <dd className="numeric text-ink">{span.started_at ? dateLabel(span.started_at) : 'not recorded'}</dd>
        </div>
        <div>
          <dt className="text-muted">Finished At</dt>
          <dd className="numeric text-ink">{span.finished_at ? dateLabel(span.finished_at) : 'in progress'}</dd>
        </div>
        <div>
          <dt className="text-muted">Retries</dt>
          <dd className="numeric font-semibold text-ink">{span.retry_count}</dd>
        </div>
      </dl>

      {span.error_message && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-xs text-red-900 [overflow-wrap:anywhere]">
          Error: {span.error_message}
        </p>
      )}

      <div className="space-y-1.5 rounded-lg border border-line bg-canvas/60 p-3">
        <p className="text-xs font-semibold text-muted">Sanitized Metadata</p>
        {metaEntries.length === 0 ? (
          <p className="text-xs text-muted">No metadata attached to this span.</p>
        ) : (
          <dl className="grid gap-x-6 gap-y-1.5 text-xs sm:grid-cols-2">
            {metaEntries.map(([key, value]) => (
              <div key={key} className="flex items-baseline justify-between gap-3 border-b border-line/50 pb-1">
                <dt className="font-mono text-muted">{key}</dt>
                <dd className="numeric font-medium text-ink [overflow-wrap:anywhere]">{formatSafeValue(value)}</dd>
              </div>
            ))}
          </dl>
        )}
      </div>

      {feedback && (
        <p role="status" className="rounded-lg bg-green-50 p-2.5 text-xs font-medium text-green-900">
          {feedback}
        </p>
      )}
      {retryError && (
        <p role="alert" className="rounded-lg bg-red-50 p-2.5 text-xs text-red-800">
          {retryError}
        </p>
      )}

      <div className="flex flex-wrap items-center gap-2 border-t border-line pt-3">
        {retryTarget && (
          <Button
            type="button"
            variant="primary"
            data-testid="trace-span-retry-btn"
            disabled={retrying}
            onClick={() => void handleRetry()}
          >
            <RotateCcw size={15} aria-hidden="true" />
            {retrying ? 'Queueing retry...' : 'Retry'}
          </Button>
        )}

        <Button asChild variant="outline">
          <Link to={`/sessions/${span.session_id}`}>
            Open Session in User Workspace
            <ExternalLink size={14} aria-hidden="true" />
          </Link>
        </Button>
      </div>
    </Card>
  );
}
