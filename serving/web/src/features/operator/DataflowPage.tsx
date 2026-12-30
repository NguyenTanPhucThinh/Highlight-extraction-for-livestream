import { RefreshCw } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';
import { api, errorMessage } from '../../shared/api/client';
import type { OperatorDataflowResponse, SessionSummary } from '../../shared/api/types';
import { dateLabel } from '../../shared/lib/format';
import { Button } from '../../shared/ui/button';
import { CardGridSkeleton } from '../../shared/ui/skeleton';
import { DagStageDetailPanel } from './DagStageDetailPanel';
import { OperatorStreamControl } from './OperatorStreamControl';
import { PipelineDagCanvas } from './PipelineDagCanvas';
import { useOperatorStream } from './useOperatorStream';

export function DataflowPage() {
  const [sessionId, setSessionId] = useState<string>('');
  const [windowMinutes, setWindowMinutes] = useState<number>(60);
  const [sessions, setSessions] = useState<SessionSummary[]>([]);
  const [dataflow, setDataflow] = useState<OperatorDataflowResponse>();
  const [selectedNodeId, setSelectedNodeId] = useState<string | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);

  useEffect(() => {
    const controller = new AbortController();
    void api
      .sessions(controller.signal)
      .then(list => {
        if (!controller.signal.aborted) setSessions(list);
      })
      .catch(() => {});
    return () => controller.abort();
  }, []);

  const loadDataflow = useCallback(
    (signal?: AbortSignal) => {
      setLoading(true);
      setError('');
      void api
        .getOperatorDataflow(
          {
            session_id: sessionId || undefined,
            window_minutes: windowMinutes,
          },
          signal,
        )
        .then(res => {
          if (signal?.aborted) return;
          setDataflow(res);
          setSelectedNodeId(prev => prev ?? res.nodes[0]?.node_id ?? null);
          setLoading(false);
        })
        .catch(err => {
          if (signal?.aborted || err?.name === 'AbortError') return;
          setError(errorMessage(err));
          setLoading(false);
        });
    },
    [sessionId, windowMinutes],
  );

  useEffect(() => {
    const controller = new AbortController();
    loadDataflow(controller.signal);
    return () => controller.abort();
  }, [loadDataflow, revision]);

  const stream = useOperatorStream({
    onDataflowSnapshot: snapshot => {
      if (!sessionId && windowMinutes === 60) {
        setDataflow(snapshot);
      }
    },
    onResync: () => setRevision(v => v + 1),
  });

  const selectedNode = dataflow?.nodes.find(n => n.node_id === selectedNodeId) ?? null;

  return (
    <div className="page-stack" data-testid="operator-dataflow-page">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="page-heading border-l-operator">
          <p className="eyebrow text-operator">System Operations</p>
          <h1>Data Flow DAG</h1>
          <p className="mt-1 text-sm text-muted">
            End-to-end 7-stage topology, queue depths, latency percentiles (ms), and Kafka topic lags.
          </p>
        </div>

        <OperatorStreamControl
          connection={stream.connection}
          paused={stream.paused}
          bufferedCount={stream.bufferedCount}
          onTogglePause={stream.togglePause}
          onApplyUpdates={stream.applyUpdates}
        />
      </div>

      <div className="flex flex-wrap items-center gap-3">
        <label className="flex items-center gap-2 text-sm font-medium">
          Scope
          <select
            className="field max-w-[260px]"
            aria-label="Scope"
            value={sessionId}
            onChange={e => setSessionId(e.target.value)}
          >
            <option value="">All Sessions (Global)</option>
            {sessions.map(s => (
              <option key={s.session_id} value={s.session_id}>
                {s.unique_id ? `@${s.unique_id}` : s.room_title || 'Session'} ({s.session_id.slice(0, 8)})
              </option>
            ))}
          </select>
        </label>

        <label className="flex items-center gap-2 text-sm font-medium">
          Window
          <select
            className="field"
            aria-label="Window"
            value={windowMinutes}
            onChange={e => setWindowMinutes(Number(e.target.value))}
          >
            <option value={15}>15m</option>
            <option value={60}>60m</option>
            <option value={360}>6h</option>
            <option value={1440}>24h</option>
          </select>
        </label>

        <Button type="button" variant="outline" onClick={() => setRevision(v => v + 1)}>
          <RefreshCw size={15} aria-hidden="true" />
          Refresh
        </Button>

        {dataflow && (
          <span className="text-xs text-muted sm:ml-auto">
            Scope: <strong className="text-ink">{dataflow.scope}</strong> ({dataflow.window_minutes}m) - Updated{' '}
            <time dateTime={dataflow.generated_at}>{dateLabel(dataflow.generated_at)}</time>
          </span>
        )}
      </div>

      {error && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error}
        </p>
      )}

      {loading && !dataflow ? (
        <CardGridSkeleton
          cards={7}
          columnsClassName="sm:grid-cols-2 lg:grid-cols-4"
          label="Loading pipeline DAG..."
        />
      ) : dataflow ? (
        <>
          <PipelineDagCanvas
            nodes={dataflow.nodes}
            edges={dataflow.edges}
            selectedNodeId={selectedNodeId}
            onSelectNode={setSelectedNodeId}
          />
          <DagStageDetailPanel
            node={selectedNode}
            edges={dataflow.edges}
            sessionId={dataflow.session_id}
          />
        </>
      ) : null}
    </div>
  );
}
