import { ArrowDown, ArrowRight } from 'lucide-react';
import type { DataflowEdge, DataflowNode } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { cn } from '../../shared/lib/utils';
import { Badge } from '../../shared/ui/badge';
import { Card } from '../../shared/ui/card';

const DAG_COLUMNS: ReadonlyArray<readonly string[]> = [
  ['collector'],
  ['stt', 'encoder'],
  ['spark_p1'],
  ['spark_p2'],
  ['cutter'],
  ['vlm_worker'],
];

const FALLBACK_LABELS: Record<string, string> = {
  collector: 'Collector',
  stt: 'STT',
  encoder: 'Feature Encoder',
  spark_p1: 'Model2 Scorer (Spark P1)',
  spark_p2: 'Clip Expansion (Spark P2)',
  cutter: 'Zero-Edit Cutter',
  vlm_worker: 'Async VLM Worker',
};

function NodeCard({
  node,
  selected,
  onSelect,
}: {
  node: DataflowNode;
  selected: boolean;
  onSelect: (nodeId: string) => void;
}) {
  return (
    <button
      type="button"
      data-testid={`dag-node-${node.node_id}`}
      aria-pressed={selected}
      onClick={() => onSelect(node.node_id)}
      className={cn(
        'flex min-h-11 w-full flex-col gap-2 rounded-xl border bg-surface p-3 text-left transition-all',
        selected
          ? 'border-operator ring-2 ring-operator/25'
          : 'border-line hover:border-operator/50 hover:bg-purple-50/15',
      )}
    >
      <div className="flex flex-wrap items-start justify-between gap-1.5">
        <div className="min-w-0">
          <p className="text-xs font-semibold text-ink">{node.label || FALLBACK_LABELS[node.node_id] || node.node_id}</p>
          <p className="font-mono text-[11px] text-muted">{node.stage}</p>
        </div>
        <Badge status={node.status} />
      </div>

      <dl className="grid grid-cols-2 gap-x-2 gap-y-1 text-[11px]">
        <div>
          <dt className="text-muted">In / Out</dt>
          <dd className="numeric font-semibold text-ink">
            {node.in_count} / {node.out_count}
          </dd>
        </div>
        <div>
          <dt className="text-muted">Queue depth</dt>
          <dd className="numeric font-semibold text-ink">{node.queue_depth}</dd>
        </div>
        <div>
          <dt className="text-muted">Err / Retry</dt>
          <dd className={cn('numeric font-semibold', node.error_count > 0 ? 'text-failed' : 'text-ink')}>
            {node.error_count} / {node.retry_count}
          </dd>
        </div>
        <div>
          <dt className="text-muted">p50 / p95</dt>
          <dd className="numeric font-semibold text-ink">
            {Math.round(node.p50_ms)} / {Math.round(node.p95_ms)} ms
          </dd>
        </div>
        <div>
          <dt className="text-muted">Avg proc</dt>
          <dd className="numeric font-medium text-ink">{Math.round(node.processing_ms.avg)} ms</dd>
        </div>
        <div>
          <dt className="text-muted">Model</dt>
          <dd className="numeric truncate font-medium text-ink" title={node.model_version ?? ''}>
            {node.model_version || 'none'}
          </dd>
        </div>
      </dl>

      <p className="text-[11px] text-muted">
        Last item: {node.last_item_at ? dateLabel(node.last_item_at) : 'No items in window'}
      </p>
    </button>
  );
}

export function PipelineDagCanvas({
  nodes,
  edges,
  selectedNodeId,
  onSelectNode,
}: {
  nodes: DataflowNode[];
  edges: DataflowEdge[];
  selectedNodeId: string | null;
  onSelectNode: (nodeId: string) => void;
}) {
  const byId = new Map(nodes.map(n => [n.node_id, n]));

  return (
    <Card className="space-y-4">
      <div className="surface-heading">
        <h2>7-Stage Pipeline DAG</h2>
        <span className="text-xs text-muted">Click any stage node to inspect worker IDs, percentiles, and edges</span>
      </div>

      <div className="pb-2 md:overflow-x-auto">
        <div className="grid grid-cols-1 gap-3 md:min-w-[980px] md:grid-cols-6 md:items-center">
          {DAG_COLUMNS.map((col, idx) => (
            <div key={col.join('-')} className="flex flex-col gap-3">
              {col.map(nodeId => {
                const node = byId.get(nodeId);
                if (!node) return null;
                return (
                  <NodeCard
                    key={nodeId}
                    node={node}
                    selected={selectedNodeId === nodeId}
                    onSelect={onSelectNode}
                  />
                );
              })}
              {idx < DAG_COLUMNS.length - 1 && (
                <>
                  <div className="hidden items-center justify-end gap-1 text-[11px] text-muted md:flex">
                    <ArrowRight size={13} className="text-operator" aria-hidden="true" />
                    <span>next stage</span>
                  </div>
                  <div className="flex items-center justify-center gap-1 text-[11px] text-muted md:hidden">
                    <ArrowDown size={13} className="text-operator" aria-hidden="true" />
                    <span>next stage</span>
                  </div>
                </>
              )}
            </div>
          ))}
        </div>
      </div>

      <div className="space-y-2 border-t border-line pt-3">
        <p className="text-xs font-semibold text-muted uppercase">Kafka Topic Edges</p>
        <div className="flex flex-wrap gap-2">
          {edges.map(edge => (
            <span
              key={`${edge.from}->${edge.to}:${edge.topic}`}
              className="flex flex-wrap items-center gap-1.5 rounded-lg border border-line bg-canvas px-2.5 py-1.5 text-xs"
            >
              <span className="font-mono text-ink">
                {edge.from} -&gt; {edge.to}
              </span>
              <span className="font-mono text-[11px] text-muted [overflow-wrap:anywhere]">({edge.topic})</span>
              <span
                className={cn(
                  'numeric whitespace-nowrap rounded px-1.5 py-0.5 text-[11px] font-semibold',
                  edge.lag !== null && edge.lag > 0 ? 'bg-amber-50 text-amber-900' : 'bg-slate-100 text-muted',
                )}
              >
                {edge.lag === null ? 'lag unavailable' : `lag ${edge.lag} msgs`}
              </span>
            </span>
          ))}
        </div>
      </div>
    </Card>
  );
}
