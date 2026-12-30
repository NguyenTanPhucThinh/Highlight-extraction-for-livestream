import { ExternalLink } from 'lucide-react';
import { useCallback, useEffect, useState } from 'react';
import { Link, useNavigate, useParams, useSearchParams } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type {
  SessionSummary,
  SessionTraceResponse,
  TraceEntityType,
  TraceSpanItem,
  TraceStatus,
} from '../../shared/api/types';
import { Button } from '../../shared/ui/button';
import { Card } from '../../shared/ui/card';
import { OperatorStreamControl } from './OperatorStreamControl';
import { TraceFilterBar } from './TraceFilterBar';
import { TraceSpanInspector } from './TraceSpanInspector';
import { TraceWaterfallTimeline } from './TraceWaterfallTimeline';
import { useOperatorStream } from './useOperatorStream';

export function SessionTracePage() {
  const { sessionId: routeSessionId } = useParams();
  const navigate = useNavigate();
  const [searchParams, setSearchParams] = useSearchParams();

  const [sessions, setSessions] = useState<SessionSummary[]>([]);
  const [activeSessionId, setActiveSessionId] = useState<string>(
    routeSessionId || searchParams.get('session') || '',
  );
  const [entityType, setEntityType] = useState<string>(searchParams.get('entity_type') ?? '');
  const [entityId, setEntityId] = useState<string>(searchParams.get('entity_id') ?? '');
  const [stage, setStage] = useState<string>(searchParams.get('stage') ?? '');
  const [status, setStatus] = useState<string>(searchParams.get('status') ?? '');
  const [onlySlowOrFailed, setOnlySlowOrFailed] = useState<boolean>(
    searchParams.get('only_slow_or_failed') === 'true',
  );
  const [queryText, setQueryText] = useState<string>(searchParams.get('q') ?? '');

  const [trace, setTrace] = useState<SessionTraceResponse>();
  const [selectedSpan, setSelectedSpan] = useState<TraceSpanItem | null>(null);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);

  useEffect(() => {
    if (routeSessionId) {
      setActiveSessionId(routeSessionId);
    } else {
      const qSession = searchParams.get('session');
      if (qSession) setActiveSessionId(qSession);
    }
  }, [routeSessionId, searchParams]);

  useEffect(() => {
    const controller = new AbortController();
    void api
      .sessions(controller.signal)
      .then(list => {
        if (controller.signal.aborted) return;
        setSessions(list);
        if (!routeSessionId && !searchParams.get('session') && list[0]) {
          setActiveSessionId(prev => prev || list[0].session_id);
        }
      })
      .catch(() => {});
    return () => controller.abort();
  }, [routeSessionId, searchParams]);

  const loadTrace = useCallback(
    (signal?: AbortSignal) => {
      if (!activeSessionId) {
        setTrace(undefined);
        setSelectedSpan(null);
        return;
      }
      setLoading(true);
      setError('');
      void api
        .getOperatorSessionTrace(
          activeSessionId,
          {
            entity_type: (entityType || undefined) as TraceEntityType | undefined,
            entity_id: entityId.trim() || undefined,
            stage: stage || undefined,
            status: (status || undefined) as TraceStatus | undefined,
            only_slow_or_failed: onlySlowOrFailed || undefined,
            q: queryText.trim() || undefined,
            limit: 200,
          },
          signal,
        )
        .then(res => {
          if (signal?.aborted) return;
          setTrace(res);
          setSelectedSpan(prev => {
            if (prev) {
              const stillPresent = res.spans.find(s => s.trace_id === prev.trace_id);
              if (stillPresent) return stillPresent;
            }
            if (entityId.trim()) {
              const matched = res.spans.find(s => s.entity_id === entityId.trim());
              if (matched) return matched;
            }
            return res.spans[0] ?? null;
          });
          setLoading(false);
        })
        .catch(err => {
          if (signal?.aborted || err?.name === 'AbortError') return;
          setError(errorMessage(err));
          setLoading(false);
        });
    },
    [activeSessionId, entityId, entityType, onlySlowOrFailed, queryText, stage, status],
  );

  useEffect(() => {
    const controller = new AbortController();
    loadTrace(controller.signal);
    return () => controller.abort();
  }, [loadTrace, revision]);

  function syncParam(key: string, val: string) {
    const next = new URLSearchParams(searchParams);
    if (val.trim()) next.set(key, val.trim());
    else next.delete(key);
    setSearchParams(next, { replace: true });
  }

  const stream = useOperatorStream({
    onTraceEvent: span => {
      if (span.session_id !== activeSessionId) return;
      if (entityType && span.entity_type !== entityType) return;
      if (entityId.trim() && span.entity_id !== entityId.trim()) return;
      if (stage && span.stage !== stage) return;
      if (status && span.status !== status) return;
      setTrace(current => {
        if (!current) return current;
        const exists = current.spans.some(s => s.trace_id === span.trace_id);
        const spans = exists
          ? current.spans.map(s => (s.trace_id === span.trace_id ? span : s))
          : [...current.spans, span];
        return { ...current, total: exists ? current.total : current.total + 1, spans };
      });
    },
    onResync: () => setRevision(v => v + 1),
  });

  function handleSessionSelect(nextId: string) {
    setActiveSessionId(nextId);
    if (routeSessionId) {
      const qs = searchParams.toString();
      navigate(`/operator/sessions/${nextId}/trace${qs ? `?${qs}` : ''}`);
    } else {
      syncParam('session', nextId);
    }
  }

  return (
    <div className="page-stack" data-testid="operator-trace-page">
      <div className="flex flex-wrap items-start justify-between gap-4">
        <div className="page-heading border-l-operator">
          <p className="eyebrow text-operator">System Operations</p>
          <h1>Session Trace Waterfall</h1>
          <p className="mt-1 text-sm text-muted">
            Per-entity queue wait vs processing spans across collector, STT, encoder, Spark, cutter, and VLM.
          </p>
        </div>

        <div className="flex flex-wrap items-center gap-2">
          <OperatorStreamControl
            connection={stream.connection}
            paused={stream.paused}
            bufferedCount={stream.bufferedCount}
            onTogglePause={stream.togglePause}
            onApplyUpdates={stream.applyUpdates}
          />
          {activeSessionId && (
            <Button asChild variant="outline">
              <Link to={`/sessions/${activeSessionId}`}>
                Open Session in User Workspace
                <ExternalLink size={14} aria-hidden="true" />
              </Link>
            </Button>
          )}
        </div>
      </div>

      <TraceFilterBar
        sessions={sessions}
        activeSessionId={activeSessionId}
        entityType={entityType}
        entityId={entityId}
        stage={stage}
        status={status}
        onlySlowOrFailed={onlySlowOrFailed}
        queryText={queryText}
        onSessionSelect={handleSessionSelect}
        onEntityTypeChange={val => {
          setEntityType(val);
          syncParam('entity_type', val);
        }}
        onEntityIdChange={val => {
          setEntityId(val);
          setSelectedSpan(null);
          syncParam('entity_id', val);
        }}
        onStageChange={val => {
          setStage(val);
          syncParam('stage', val);
        }}
        onStatusChange={val => {
          setStatus(val);
          syncParam('status', val);
        }}
        onOnlySlowOrFailedChange={checked => {
          setOnlySlowOrFailed(checked);
          syncParam('only_slow_or_failed', checked ? 'true' : '');
        }}
        onQueryTextChange={val => {
          setQueryText(val);
          syncParam('q', val);
        }}
        onRefresh={() => setRevision(v => v + 1)}
      />

      {error && (
        <p role="alert" className="rounded-lg bg-red-50 p-3 text-sm text-red-800">
          {error}
        </p>
      )}

      {!activeSessionId ? (
        <Card className="text-sm text-muted">Select a session to inspect its pipeline execution trace.</Card>
      ) : loading && !trace ? (
        <p role="status" className="text-sm text-muted">
          Loading session trace spans...
        </p>
      ) : trace ? (
        <>
          <TraceWaterfallTimeline
            spans={trace.spans}
            total={trace.total}
            selectedTraceId={selectedSpan?.trace_id ?? null}
            onSelectSpan={setSelectedSpan}
          />
          <TraceSpanInspector span={selectedSpan} onRetried={() => setRevision(v => v + 1)} />
        </>
      ) : null}
    </div>
  );
}
