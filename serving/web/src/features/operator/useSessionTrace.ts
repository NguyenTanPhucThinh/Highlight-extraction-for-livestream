import { useCallback, useEffect, useState } from 'react';
import { useNavigate, useParams, useSearchParams } from 'react-router-dom';
import { api, errorMessage } from '../../shared/api/client';
import type {
  HighlightLineageResponse,
  SessionSummary,
  SessionTraceResponse,
  SessionTraceSummaryResponse,
  TraceEntityType,
  TraceSpanItem,
  TraceStatus,
} from '../../shared/api/types';
import type { SelectedLineageTarget } from './HighlightLineagePanel';
import { mergeLineageSegments, resolveTraceUrlState, type TraceViewTab } from './operatorUtils';
import { useOperatorStream } from './useOperatorStream';

const ALL_SPANS_LIMIT = 30;
const SEGMENT_BATCH_LIMIT = 10;

export function useSessionTrace() {
  const { sessionId: routeSessionId } = useParams();
  const navigate = useNavigate();
  const [searchParams, setSearchParams] = useSearchParams();
  const initial = resolveTraceUrlState(searchParams);

  const [sessions, setSessions] = useState<SessionSummary[]>([]);
  const [activeSessionId, setActiveSessionId] = useState<string>(routeSessionId || searchParams.get('session') || '');
  const [activeTab, setActiveTab] = useState<TraceViewTab>(initial.view);
  const [selectedClipId, setSelectedClipId] = useState<string | null>(initial.clipId);
  const [expandedStage, setExpandedStage] = useState<string | null>(initial.stage || null);
  const [entityType, setEntityType] = useState<string>(initial.entityType);
  const [entityId, setEntityId] = useState<string>(initial.entityId);
  const [stage, setStage] = useState<string>(initial.stage);
  const [status, setStatus] = useState<string>(initial.status);
  const [onlySlowOrFailed, setOnlySlowOrFailed] = useState<boolean>(initial.onlySlowOrFailed);
  const [queryText, setQueryText] = useState<string>(initial.queryText);

  const [summary, setSummary] = useState<SessionTraceSummaryResponse | null>(null);
  const [loadingSummary, setLoadingSummary] = useState(false);
  const [lineage, setLineage] = useState<HighlightLineageResponse | null>(null);
  const [loadingLineage, setLoadingLineage] = useState(false);
  const [loadingMoreSegments, setLoadingMoreSegments] = useState(false);
  const [lineageError, setLineageError] = useState('');
  const [trace, setTrace] = useState<SessionTraceResponse | null>(null);
  const [loadingTrace, setLoadingTrace] = useState(false);
  const [loadingMoreSpans, setLoadingMoreSpans] = useState(false);
  const [selectedSpan, setSelectedSpan] = useState<TraceSpanItem | null>(null);
  const [selectedLineage, setSelectedLineage] = useState<SelectedLineageTarget | null>(null);
  const [error, setError] = useState('');
  const [revision, setRevision] = useState(0);

  useEffect(() => {
    if (routeSessionId) setActiveSessionId(routeSessionId);
    else if (searchParams.get('session')) setActiveSessionId(searchParams.get('session')!);
    const parsed = resolveTraceUrlState(searchParams);
    setActiveTab(parsed.view);
    if (parsed.clipId) setSelectedClipId(parsed.clipId);
    if (parsed.stage) setExpandedStage(parsed.stage);
    setEntityType(parsed.entityType);
    setEntityId(parsed.entityId);
    setStage(parsed.stage);
    setStatus(parsed.status);
    setOnlySlowOrFailed(parsed.onlySlowOrFailed);
    setQueryText(parsed.queryText);
  }, [routeSessionId, searchParams]);

  useEffect(() => {
    const controller = new AbortController();
    void api
      .sessions({ limit: 50, offset: 0 }, controller.signal)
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

  useEffect(() => {
    if (!activeSessionId) {
      setSummary(null);
      return;
    }
    const controller = new AbortController();
    setLoadingSummary(true);
    setError('');
    void api
      .getOperatorSessionTraceSummary(activeSessionId, controller.signal)
      .then(res => {
        if (controller.signal.aborted) return;
        setSummary(res);
        setLoadingSummary(false);
        setSelectedClipId(prev => {
          if (prev && res.highlights.some(h => h.clip_id === prev)) return prev;
          return res.highlights.find(h => h.clip_id)?.clip_id ?? null;
        });
      })
      .catch(err => {
        if (controller.signal.aborted || err?.name === 'AbortError') return;
        setError(errorMessage(err));
        setLoadingSummary(false);
      });
    return () => controller.abort();
  }, [activeSessionId, revision]);

  useEffect(() => {
    if (!activeSessionId || activeTab !== 'highlight' || !summary?.has_trace_data || !selectedClipId) {
      if (!selectedClipId) setLineage(null);
      return;
    }
    const controller = new AbortController();
    setLoadingLineage(true);
    setLineageError('');
    void api
      .getOperatorHighlightLineage(
        activeSessionId,
        selectedClipId,
        { segment_offset: 0, segment_limit: SEGMENT_BATCH_LIMIT },
        controller.signal,
      )
      .then(res => {
        if (controller.signal.aborted) return;
        setLineage(res);
        setLoadingLineage(false);
        const defaultStep = res.steps.find(s => s.status === 'FAILED') ?? res.steps.find(s => !s.is_grouped) ?? res.steps[0];
        if (defaultStep) {
          setSelectedLineage({ step: defaultStep, summary: res.highlight_summary, span: defaultStep.spans[0] ?? null });
        }
      })
      .catch(err => {
        if (controller.signal.aborted || err?.name === 'AbortError') return;
        setLineageError(errorMessage(err));
        setLoadingLineage(false);
      });
    return () => controller.abort();
  }, [activeSessionId, activeTab, selectedClipId, summary?.has_trace_data, revision]);

  const loadAllSpans = useCallback(
    (signal?: AbortSignal) => {
      if (!activeSessionId || activeTab !== 'all' || !summary?.has_trace_data) return;
      setLoadingTrace(true);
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
            limit: ALL_SPANS_LIMIT,
            offset: 0,
          },
          signal,
        )
        .then(res => {
          if (signal?.aborted) return;
          setTrace(res);
          setSelectedSpan(prev => (prev && res.spans.find(s => s.trace_id === prev.trace_id)) || res.spans[0] || null);
          setLoadingTrace(false);
        })
        .catch(err => {
          if (signal?.aborted || err?.name === 'AbortError') return;
          setError(errorMessage(err));
          setLoadingTrace(false);
        });
    },
    [activeSessionId, activeTab, entityId, entityType, onlySlowOrFailed, queryText, stage, status, summary?.has_trace_data],
  );

  useEffect(() => {
    const controller = new AbortController();
    loadAllSpans(controller.signal);
    return () => controller.abort();
  }, [loadAllSpans, revision]);

  const updateParams = useCallback(
    (mutator: (next: URLSearchParams) => void) => {
      const next = new URLSearchParams(searchParams);
      mutator(next);
      setSearchParams(next, { replace: true });
    },
    [searchParams, setSearchParams],
  );

  async function handleLoadMoreSegments() {
    if (!activeSessionId || !selectedClipId || !lineage || loadingMoreSegments) return;
    const groupedStep = lineage.steps.find(s => s.is_grouped && s.has_more_spans);
    const nextOffset = groupedStep ? groupedStep.spans.length : lineage.segment_offset + SEGMENT_BATCH_LIMIT;
    setLoadingMoreSegments(true);
    try {
      const next = await api.getOperatorHighlightLineage(activeSessionId, selectedClipId, {
        segment_offset: nextOffset,
        segment_limit: SEGMENT_BATCH_LIMIT,
      });
      setLineage(curr => (curr ? mergeLineageSegments(curr, next) : next));
    } catch (err) {
      setLineageError(errorMessage(err));
    } finally {
      setLoadingMoreSegments(false);
    }
  }

  async function handleLoadMoreAllSpans() {
    if (!activeSessionId || !trace || loadingMoreSpans || !trace.has_more) return;
    setLoadingMoreSpans(true);
    try {
      const next = await api.getOperatorSessionTrace(activeSessionId, {
        entity_type: (entityType || undefined) as TraceEntityType | undefined,
        entity_id: entityId.trim() || undefined,
        stage: stage || undefined,
        status: (status || undefined) as TraceStatus | undefined,
        only_slow_or_failed: onlySlowOrFailed || undefined,
        q: queryText.trim() || undefined,
        limit: ALL_SPANS_LIMIT,
        offset: trace.spans.length,
      });
      setTrace(curr => {
        if (!curr) return next;
        const seen = new Set(curr.spans.map(s => s.trace_id));
        return { ...next, spans: [...curr.spans, ...next.spans.filter(s => !seen.has(s.trace_id))] };
      });
    } catch (err) {
      setError(errorMessage(err));
    } finally {
      setLoadingMoreSpans(false);
    }
  }

  const stream = useOperatorStream({
    onTraceEvent: span => {
      if (span.session_id !== activeSessionId || activeTab !== 'all') return;
      setTrace(curr => {
        if (!curr) return curr;
        const exists = curr.spans.some(s => s.trace_id === span.trace_id);
        const spans = exists ? curr.spans.map(s => (s.trace_id === span.trace_id ? span : s)) : [...curr.spans, span];
        return { ...curr, total: exists ? curr.total : curr.total + 1, spans };
      });
    },
    onResync: () => setRevision(v => v + 1),
  });

  function handleSelectTab(tab: TraceViewTab) {
    setActiveTab(tab);
    updateParams(next => {
      next.set('view', tab);
      if (tab === 'highlight' && selectedClipId) next.set('clip_id', selectedClipId);
    });
  }

  function handleFunnelStageClick(clickedStage: string) {
    setActiveTab('stage');
    setExpandedStage(clickedStage);
    updateParams(next => {
      next.set('view', 'stage');
      next.set('stage', clickedStage);
    });
  }

  function handleSessionSelect(nextId: string) {
    setActiveSessionId(nextId);
    setSelectedClipId(null);
    setSelectedLineage(null);
    setSelectedSpan(null);
    if (routeSessionId) {
      const qs = searchParams.toString();
      navigate(`/operator/sessions/${nextId}/trace${qs ? `?${qs}` : ''}`);
    } else {
      updateParams(next => next.set('session', nextId));
    }
  }

  return {
    sessions,
    activeSessionId,
    activeTab,
    selectedClipId,
    setSelectedClipId,
    expandedStage,
    setExpandedStage,
    entityType,
    setEntityType,
    entityId,
    setEntityId,
    stage,
    setStage,
    status,
    setStatus,
    onlySlowOrFailed,
    setOnlySlowOrFailed,
    queryText,
    setQueryText,
    summary,
    loadingSummary,
    lineage,
    loadingLineage,
    loadingMoreSegments,
    lineageError,
    trace,
    loadingTrace,
    loadingMoreSpans,
    selectedSpan,
    setSelectedSpan,
    selectedLineage,
    setSelectedLineage,
    error,
    revision,
    refresh: () => setRevision(v => v + 1),
    stream,
    updateParams,
    handleSelectTab,
    handleFunnelStageClick,
    handleSessionSelect,
    handleLoadMoreSegments,
    handleLoadMoreAllSpans,
  };
}
