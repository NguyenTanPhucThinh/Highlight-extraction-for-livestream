import { ExternalLink } from 'lucide-react';
import { Link } from 'react-router-dom';
import type { DataflowEdge, DataflowNode } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Badge } from '../../shared/ui/badge';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';

const NODE_TO_SERVICE: Record<string, string> = {
  collector: 'collector',
  stt: 'stt',
  encoder: 'model-service',
  spark_p1: 'spark',
  spark_p2: 'spark',
  cutter: 'cutter',
  vlm_worker: 'vlm-worker',
};

export function DagStageDetailPanel({
  node,
  edges,
  sessionId,
}: {
  node: DataflowNode | null;
  edges: DataflowEdge[];
  sessionId?: string | null;
}) {
  if (!node) {
    return (
      <Card data-testid="dag-node-detail" className="text-sm text-muted">
        Select a pipeline stage node above to inspect queue wait percentiles, worker IDs, and topic lags.
      </Card>
    );
  }

  const relatedEdges = edges.filter(edge => edge.from === node.node_id || edge.to === node.node_id);
  const serviceName = NODE_TO_SERVICE[node.node_id] ?? '';
  const logsHref = `/operator/logs?${new URLSearchParams({
    ...(serviceName ? { service: serviceName } : {}),
    ...(sessionId ? { session_id: sessionId } : {}),
  }).toString()}`;
  const traceHref = sessionId
    ? `/operator/sessions/${sessionId}/trace?stage=${encodeURIComponent(node.stage)}`
    : `/operator/trace?stage=${encodeURIComponent(node.stage)}`;

  return (
    <Card data-testid="dag-node-detail" className="space-y-4" role="region" aria-label={`${node.label} stage details`}>
      <div className="surface-heading">
        <div className="space-y-0.5">
          <p className="text-xs font-semibold text-operator uppercase">Stage Detail</p>
          <h2>{node.label}</h2>
          <p className="font-mono text-xs text-muted">
            node: {node.node_id} - stage: {node.stage}
          </p>
        </div>
        <Badge status={node.status} />
      </div>

      <div className="grid gap-3 sm:grid-cols-2 lg:grid-cols-4">
        <div className="rounded-lg border border-line bg-canvas/60 p-3 text-xs">
          <p className="font-semibold text-muted">Queue Wait Percentiles (ms)</p>
          <p className="numeric mt-1 text-sm font-semibold text-ink">
            p50 {Math.round(node.wait_ms.p50)} ms / p95 {Math.round(node.wait_ms.p95)} ms
          </p>
          <p className="numeric text-muted">avg {Math.round(node.wait_ms.avg)} ms</p>
        </div>

        <div className="rounded-lg border border-line bg-canvas/60 p-3 text-xs">
          <p className="font-semibold text-muted">Processing Percentiles (ms)</p>
          <p className="numeric mt-1 text-sm font-semibold text-ink">
            p50 {Math.round(node.processing_ms.p50)} ms / p95 {Math.round(node.processing_ms.p95)} ms
          </p>
          <p className="numeric text-muted">avg {Math.round(node.processing_ms.avg)} ms</p>
        </div>

        <div className="rounded-lg border border-line bg-canvas/60 p-3 text-xs">
          <p className="font-semibold text-muted">Counters & Model</p>
          <p className="numeric mt-1 text-ink">
            in {node.in_count} / out {node.out_count} / queue {node.queue_depth}
          </p>
          <p className="numeric text-muted">
            errors {node.error_count} / retries {node.retry_count} - model {node.model_version || 'none'}
          </p>
        </div>

        <div className="rounded-lg border border-line bg-canvas/60 p-3 text-xs">
          <p className="font-semibold text-muted">Active Worker IDs</p>
          {node.worker_ids.length === 0 ? (
            <p className="mt-1 text-muted">No worker IDs reported in window</p>
          ) : (
            <p className="mt-1 font-mono text-ink [overflow-wrap:anywhere]">{node.worker_ids.join(', ')}</p>
          )}
          <p className="mt-1 text-muted">
            Last item: {node.last_item_at ? dateLabel(node.last_item_at) : 'No items'}
          </p>
        </div>
      </div>

      {relatedEdges.length > 0 && (
        <div className="space-y-1.5">
          <p className="text-xs font-semibold text-muted">Connected Kafka Edges</p>
          <div className="flex flex-wrap gap-2">
            {relatedEdges.map(edge => (
              <span
                key={`${edge.from}-${edge.to}-${edge.topic}`}
                className="inline-flex flex-wrap items-center gap-x-1 rounded-lg border border-line bg-canvas px-2.5 py-1 text-xs"
              >
                <span className="font-mono font-medium text-ink">
                  {edge.from} -&gt; {edge.to}
                </span>
                <span className="font-mono text-muted">[{edge.topic}]:</span>
                <span className="numeric font-semibold text-ink">
                  {edge.lag === null ? 'lag unavailable' : `${edge.lag} msgs`}
                </span>
              </span>
            ))}
          </div>
        </div>
      )}

      <div className="flex flex-wrap gap-2 border-t border-line pt-3">
        <Button asChild variant="outline">
          <Link to={traceHref}>
            Inspect Stage in Trace
            <ExternalLink size={14} aria-hidden="true" />
          </Link>
        </Button>
        <Button asChild variant="outline">
          <Link to={logsHref}>
            View Service Logs
            <ExternalLink size={14} aria-hidden="true" />
          </Link>
        </Button>
        {sessionId && (
          <Button asChild variant="outline">
            <Link to={`/sessions/${sessionId}`}>
              Open Session in User Workspace
              <ExternalLink size={14} aria-hidden="true" />
            </Link>
          </Button>
        )}
      </div>
    </Card>
  );
}
