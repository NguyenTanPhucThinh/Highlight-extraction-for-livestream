import { ExternalLink, RotateCcw } from 'lucide-react';
import { useEffect, useState } from 'react';
import { Link } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type {
  HighlightLineageStep,
  HighlightLineageSummary,
  TraceSpanItem,
} from '../../shared/api/types';
import { byteLabel, dateLabel, timeRange } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { formatMs, formatSafeValue, resolveSpanRetryTarget } from './operatorUtils';

function buildBusinessFacts(
  stage: string,
  span: TraceSpanItem | null,
  step: HighlightLineageStep | null,
  summary: HighlightLineageSummary | null,
): Array<{ label: string; value: string }> {
  const meta = span?.metadata_json ?? {};
  const facts: Array<{ label: string; value: string }> = [];

  if (stage === 'collect_segment' || stage === 'stt_api' || stage === 'feature_encode') {
    const segIdx = meta.segment_index ?? (span?.entity_type === 'segment' ? span.entity_id : null);
    if (segIdx !== null && segIdx !== undefined) {
      facts.push({ label: 'Segment index', value: `#${formatSafeValue(segIdx)}` });
    }
    if (typeof meta.actual_start_sec === 'number' && typeof meta.actual_end_sec === 'number') {
      facts.push({ label: 'Segment window', value: timeRange(meta.actual_start_sec, meta.actual_end_sec) });
    }
    if (step) {
      facts.push({ label: 'Covered segments', value: `${step.total_spans} segment(s)` });
    } else if (summary) {
      facts.push({ label: 'Covered segments', value: `${summary.covered_segment_count} segment(s)` });
    }
  } else if (stage === 'model2_predict') {
    const score = meta.peak_score ?? meta.confidence ?? summary?.confidence;
    const threshold = meta.threshold;
    if (score !== undefined) {
      facts.push({
        label: 'Peak score vs threshold',
        value: threshold !== undefined ? `${formatSafeValue(score)} (min ${formatSafeValue(threshold)})` : formatSafeValue(score),
      });
    }
    if (meta.seed_frame !== undefined || summary?.seed_frame !== null) {
      facts.push({ label: 'Seed frame', value: `#${formatSafeValue(meta.seed_frame ?? summary?.seed_frame)}` });
    }
  } else if (stage === 'expand_clip') {
    const mode = meta.expansion_mode ?? summary?.expansion_mode;
    if (mode !== undefined) {
      facts.push({ label: 'Expansion mode', value: formatSafeValue(mode) });
    }
    if (typeof meta.start_sec === 'number' && typeof meta.end_sec === 'number') {
      facts.push({ label: 'Clip window', value: timeRange(meta.start_sec, meta.end_sec) });
    } else if (summary) {
      facts.push({ label: 'Clip window', value: timeRange(summary.start_sec, summary.end_sec) });
    }
  } else if (stage === 'clip_cut') {
    if (meta.cut_mode !== undefined) {
      facts.push({ label: 'Cut mode', value: formatSafeValue(meta.cut_mode) });
    }
    if (typeof meta.file_size_bytes === 'number') {
      facts.push({ label: 'Output file size', value: byteLabel(meta.file_size_bytes) });
    }
    if (summary) {
      facts.push({ label: 'Clip window', value: timeRange(summary.start_sec, summary.end_sec) });
    }
  } else if (stage === 'vlm_enrich') {
    if (meta.best_frame_index !== undefined) {
      facts.push({ label: 'Selected keyframe', value: `#${formatSafeValue(meta.best_frame_index)}` });
    }
    const product = meta.product_name ?? summary?.product_name;
    const price = meta.price_text ?? summary?.price_text;
    if (product) {
      facts.push({ label: 'Detected product', value: price ? `${product} (${price})` : String(product) });
    }
    if (summary?.promo_text) {
      facts.push({ label: 'Promo highlight', value: summary.promo_text });
    }
  }

  return facts;
}

export function TraceSpanInspector({
  span,
  lineageStep = null,
  highlightSummary = null,
  onRetried,
}: {
  span: TraceSpanItem | null;
  lineageStep?: HighlightLineageStep | null;
  highlightSummary?: HighlightLineageSummary | null;
  onRetried?: () => void;
}) {
  const [retrying, setRetrying] = useState(false);
  const [feedback, setFeedback] = useState('');
  const [retryError, setRetryError] = useState('');

  useEffect(() => {
    setFeedback('');
    setRetryError('');
  }, [span?.trace_id, lineageStep?.step_number]);

  if (!span && !lineageStep) {
    return (
      <Card data-testid="trace-span-inspector" className="text-sm text-muted">
        Click any lineage step or waterfall span above to inspect business context, timestamps, worker ID, sanitized metadata, and retry options.
      </Card>
    );
  }

  const activeStage = span?.stage ?? lineageStep!.stage;
  const activeSessionId = span?.session_id ?? highlightSummary?.session_id ?? '';
  const activeStatus = span?.status ?? lineageStep!.status;
  const activeService = span?.service_name ?? lineageStep!.service_name;
  const workerLabel = span
    ? span.worker_id || 'unassigned'
    : lineageStep?.worker_ids.length
      ? lineageStep.worker_ids.join(', ')
      : 'unassigned';
  const waitMs = span ? span.wait_ms : lineageStep?.total_wait_ms;
  const procMs = span ? span.processing_ms : lineageStep?.total_processing_ms;
  const totalMs = span
    ? span.total_ms
    : (lineageStep?.total_wait_ms ?? 0) + (lineageStep?.total_processing_ms ?? 0);
  const startedAt = span ? span.started_at : lineageStep?.started_at ?? null;
  const finishedAt = span ? span.finished_at : lineageStep?.finished_at ?? null;
  const errorMessageText = span?.error_message ?? lineageStep?.error_message ?? null;
  const retryCount = span ? span.retry_count : lineageStep?.retrying_count ?? 0;

  const retryTarget = span ? resolveSpanRetryTarget(span) : null;
  const metaEntries = Object.entries(span?.metadata_json ?? {});
  const businessFacts = buildBusinessFacts(activeStage, span, lineageStep, highlightSummary);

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
    <Card data-testid="trace-span-inspector" className="space-y-4" role="region" aria-label="Step and span inspector">
      <div className="surface-heading">
        <div className="space-y-0.5">
          <p className="text-xs font-semibold text-operator uppercase">Hybrid Step & Span Inspector</p>
          <h2 className="font-mono text-base">
            {lineageStep ? `${lineageStep.step_number}. ${lineageStep.label}` : activeStage}{' '}
            {span ? `(${span.entity_type}: ${span.entity_id})` : ''}
          </h2>
        </div>
        <Badge status={activeStatus} />
      </div>

      <div className="grid gap-4 lg:grid-cols-2">
        <div
          data-testid="inspector-business-card"
          className="space-y-2.5 rounded-lg border border-line bg-canvas/60 p-3"
        >
          <p className="text-xs font-semibold text-ink uppercase">Business Context</p>
          <p className="text-sm text-ink">
            {lineageStep?.business_context ||
              `Executed stage ${activeStage} via ${activeService} for ${span?.entity_type ?? 'entity'} ${span?.entity_id ?? ''}.`}
          </p>
          {businessFacts.length > 0 && (
            <dl className="grid gap-2 border-t border-line/70 pt-2 text-xs sm:grid-cols-2">
              {businessFacts.map(fact => (
                <div key={fact.label}>
                  <dt className="text-muted">{fact.label}</dt>
                  <dd className="numeric font-semibold text-ink [overflow-wrap:anywhere]">{fact.value}</dd>
                </div>
              ))}
            </dl>
          )}
        </div>

        <div
          data-testid="inspector-technical-card"
          className="space-y-2.5 rounded-lg border border-line bg-canvas/60 p-3"
        >
          <p className="text-xs font-semibold text-ink uppercase">Technical Telemetry</p>
          <dl className="grid gap-2.5 text-xs sm:grid-cols-2">
            <div>
              <dt className="text-muted">Service / Worker</dt>
              <dd className="font-mono font-semibold text-ink [overflow-wrap:anywhere]">
                {activeService} / {workerLabel}
              </dd>
            </div>
            <div>
              <dt className="text-muted">Queue Wait / Processing</dt>
              <dd className="numeric font-semibold text-ink">
                {formatMs(waitMs)} / {formatMs(procMs)} ({formatMs(totalMs)})
              </dd>
            </div>
            <div>
              <dt className="text-muted">Queued / Started</dt>
              <dd className="numeric text-ink">
                {span?.queued_at ? dateLabel(span.queued_at) : 'not recorded'} /{' '}
                {startedAt ? dateLabel(startedAt) : 'not recorded'}
              </dd>
            </div>
            <div>
              <dt className="text-muted">Finished / Retries</dt>
              <dd className="numeric text-ink">
                {finishedAt ? dateLabel(finishedAt) : 'in progress'} · {retryCount} retries
              </dd>
            </div>
          </dl>
        </div>
      </div>

      {errorMessageText && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-xs text-red-900 [overflow-wrap:anywhere]">
          Error: {errorMessageText}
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

        {activeSessionId && (
          <Button asChild variant="outline">
            <Link to={`/sessions/${activeSessionId}`}>
              Open Session in User Workspace
              <ExternalLink size={14} aria-hidden="true" />
            </Link>
          </Button>
        )}
      </div>
    </Card>
  );
}
